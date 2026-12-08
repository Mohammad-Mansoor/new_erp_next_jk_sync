"""Cloud-to-Branch durable synchronization status feed (Phase C).

Components:
- Cloud status-change producer (`append_status_changes_in_tx`): appends redacted transitions
  into `jk_sync_status_change` keyed by monotonically locked `(branch_id, cursor_seq)` in
  `jk_sync_branch_cursor` (`L11`, acquired strictly at the end of existing transactions).
- Cloud status-pull API (`pull_branch_status_changes`, `handle_get_branch_status_updates_request`):
  HMAC-SHA256 authenticated paginated cursor feed enforcing strict per-branch isolation.
- Branch status poller (`poll_branch_status_feedback`, `apply_status_change_page_in_tx`): fetches
  pages using `Branch Sync Config.last_status_cursor`, applies updates idempotently inside
  `strict_sync_transaction`, preserves terminal outcomes, and commits `last_status_cursor`
  atomically with the applied page.
"""

from __future__ import annotations

import json
import time
import uuid
from datetime import datetime
from typing import Any

import frappe
import requests
from frappe.utils import cint, now_datetime

from jk_sync.db.tx import strict_sync_transaction
from jk_sync.sync.runtime_locks import (
	RUNTIME_LOCK_TABLE,
	append_error_history,
	get_runtime_marker,
	record_runtime_marker,
	redact_sensitive_text,
)

STATUS_CHANGE_TABLE = "`jk_sync_status_change`"
BRANCH_CURSOR_TABLE = "`jk_sync_branch_cursor`"
OUTBOX_TABLE = "`tabBranch Sync Outbox`"
INBOX_TABLE = "`tabBranch Sync Inbox`"

STATUS_CURSOR_LOCK_NAME = "branch_status_cursor_lock"
MARKER_STATUS_POLL_LAST = "telemetry:status_poll_last"
MARKER_STATUS_POLL_STATE = "telemetry:status_poll_state"
MARKER_STATUS_POLL_GAP = "telemetry:status_poll_gap"
MARKER_CLOUD_LAST_COMM = "telemetry:cloud_last_comm"

DEFAULT_STATUS_PAGE_LIMIT = 200
MAX_STATUS_PAGE_LIMIT = 500
RECONCILE_PAGE_LIMIT = 200
RECONCILE_UNRESOLVED_OUTBOX_STATUSES = (
	"SENT_AWAITING_PROCESSING",
	"BLOCKED_CLOUD",
	"DEAD_LETTER_CLOUD",
	"RETRY_SEND",
	"RETRYABLE_FAILED",
	"SENDING",
)


def _coerce_dt(value: Any) -> datetime:
	if isinstance(value, datetime):
		return value.replace(microsecond=0)
	if isinstance(value, str) and value.strip():
		return datetime.fromisoformat(value.strip().replace(" ", "T")).replace(microsecond=0)
	val = now_datetime()
	return val.replace(microsecond=0) if isinstance(val, datetime) else datetime.utcnow().replace(microsecond=0)


def _clear_branch_config_cache() -> None:
	"""Clear Frappe document and Singles value caches for Branch Sync Config."""
	try:
		frappe.clear_document_cache("Branch Sync Config", "Branch Sync Config")
	except Exception:
		pass
	if hasattr(frappe.db, "value_cache") and isinstance(frappe.db.value_cache, dict):
		frappe.db.value_cache.pop("Branch Sync Config", None)


def _ensure_branch_cursor_lock_row() -> None:
	"""Ensure singleton PK lock row exists in `jk_sync_runtime_lock` outside strict transactions."""
	existing = frappe.db.sql(
		f"SELECT 1 FROM {RUNTIME_LOCK_TABLE} WHERE `lock_name` = %s LIMIT 1",
		(STATUS_CURSOR_LOCK_NAME,),
	)
	if existing:
		return
	frappe.db.sql(
		f"""
		INSERT IGNORE INTO {RUNTIME_LOCK_TABLE}
			(`lock_name`, `locked_by`, `claim_token`, `lease_expires_at`, `fence_version`, `updated_at`)
		VALUES (%s, NULL, NULL, NULL, 0, %s)
		""",
		(STATUS_CURSOR_LOCK_NAME, _coerce_dt(None)),
	)
	if not getattr(frappe.local, "_in_strict_sync_tx", False):
		frappe.db.commit()


def get_local_status_cursor(*, for_update: bool = False) -> int:
	"""Read the authoritative monotonic local status cursor from `tabSingles`."""
	lock_sql = " FOR UPDATE" if for_update else ""
	rows = frappe.db.sql(
		f"""
		SELECT `value`
		FROM `tabSingles`
		WHERE `doctype` = 'Branch Sync Config'
		  AND `field` = 'last_status_cursor'
		{lock_sql}
		"""
	)
	best = 0
	for (val,) in rows or ():
		try:
			parsed = int(str(val).strip())
			if parsed > best:
				best = parsed
		except Exception:
			continue
	return best


def set_local_status_cursor_in_tx(target_cursor: int, *, min_only: bool = True) -> int:
	"""Atomically persist `Branch Sync Config.last_status_cursor` inside an active transaction.

	Acquires a point-PK exclusive lock in `jk_sync_runtime_lock` (`STATUS_CURSOR_LOCK_NAME`)
	without prior `INSERT IGNORE` S-lock contention, uses Frappe's `set_single_value()` so
	zero duplicate rows are ever created in `tabSingles`, enforces monotonicity when
	`min_only=True`, and invalidates Redis doc cache cleanly on commit.
	"""
	lock_rows = frappe.db.sql(
		f"SELECT `fence_version` FROM {RUNTIME_LOCK_TABLE} WHERE `lock_name` = %s FOR UPDATE",
		(STATUS_CURSOR_LOCK_NAME,),
	)
	if not lock_rows:
		frappe.db.sql(
			f"""
			INSERT IGNORE INTO {RUNTIME_LOCK_TABLE}
				(`lock_name`, `locked_by`, `claim_token`, `lease_expires_at`, `fence_version`, `updated_at`)
			VALUES (%s, NULL, NULL, NULL, 0, %s)
			""",
			(STATUS_CURSOR_LOCK_NAME, _coerce_dt(None)),
		)
		frappe.db.sql(
			f"SELECT `fence_version` FROM {RUNTIME_LOCK_TABLE} WHERE `lock_name` = %s FOR UPDATE",
			(STATUS_CURSOR_LOCK_NAME,),
		)
	cur_cursor = get_local_status_cursor(for_update=True)
	desired = max(0, int(target_cursor))
	resolved = max(cur_cursor, desired) if min_only else desired

	frappe.db.set_single_value(
		"Branch Sync Config",
		"last_status_cursor",
		str(resolved),
		update_modified=False,
	)
	if hasattr(frappe.db, "after_commit") and hasattr(frappe.db.after_commit, "add"):
		frappe.db.after_commit.add(_clear_branch_config_cache)
	return resolved


def is_status_feed_enabled() -> bool:
	"""Return True iff this site is Cloud Sync V2 enabled (`is_cloud=1` AND `sync_v2_enabled=1`)."""
	rows = frappe.db.sql(
		"SELECT field, value FROM `tabSingles` "
		"WHERE doctype = 'Branch Sync Config' AND field IN ('is_cloud', 'sync_v2_enabled')"
	)
	values = {field: val for field, val in rows} if rows else {}
	return cint(values.get("is_cloud", 0)) == 1 and cint(values.get("sync_v2_enabled", 0)) == 1


def append_status_changes_in_tx(
	changes: list[dict[str, Any]],
	*,
	now: datetime | None = None,
	force: bool = False,
) -> int:
	"""Durably append Cloud Inbox state changes into `jk_sync_status_change` inside an active tx.

	Lock order: acquires `jk_sync_branch_cursor` (`branch_id` ASC) strictly AFTER all Inbox,
	ERPNext, Group, Anchor, Dependency, Recompute, and DLQ locks (`L11`).
	"""
	if not changes:
		return 0
	if not force and not is_status_feed_enabled():
		return 0

	ts = now or now_datetime()
	by_branch: dict[str, list[dict[str, Any]]] = {}
	seen_in_call: set[tuple[str, str, str]] = set()

	for item in changes:
		branch_id = str(item.get("branch_id") or "").strip()
		event_id = str(item.get("event_id") or "").strip()
		new_status = str(item.get("status") or "").strip()
		prev_status = item.get("prev_status")
		if not branch_id or not event_id or not new_status:
			continue
		if prev_status is not None and str(prev_status).strip() == new_status:
			continue
		dedup_key = (branch_id, event_id, new_status)
		if dedup_key in seen_in_call:
			continue
		seen_in_call.add(dedup_key)
		by_branch.setdefault(branch_id, []).append(item)

	if not by_branch:
		return 0

	inserted = 0
	for branch_id in sorted(by_branch.keys()):
		branch_items = by_branch[branch_id]
		frappe.db.sql(
			f"""
			INSERT IGNORE INTO {BRANCH_CURSOR_TABLE}
				(`branch_id`, `last_seq`, `min_retained_seq`, `updated_at`)
			VALUES (%s, 0, 0, %s)
			""",
			(branch_id, ts),
		)
		cur_rows = frappe.db.sql(
			f"""
			SELECT `last_seq`
			FROM {BRANCH_CURSOR_TABLE}
			WHERE `branch_id` = %s
			FOR UPDATE
			""",
			(branch_id,),
		)
		base_seq = int(cur_rows[0][0] or 0) if cur_rows else 0
		next_end_seq = base_seq + len(branch_items)

		frappe.db.sql(
			f"""
			UPDATE {BRANCH_CURSOR_TABLE}
			SET `last_seq` = %s, `updated_at` = %s
			WHERE `branch_id` = %s
			""",
			(next_end_seq, ts, branch_id),
		)

		values_sql: list[str] = []
		params: list[Any] = []
		for offset, item in enumerate(branch_items, start=1):
			cursor_seq = base_seq + offset
			err_summary = redact_sensitive_text(item.get("error_summary"), max_len=500)
			changed_at = item.get("changed_at") or ts
			values_sql.append("(%s, %s, %s, %s, %s, %s, %s, %s, %s)")
			params.extend(
				[
					branch_id,
					cursor_seq,
					str(item["event_id"])[:140],
					str(item["status"])[:32],
					(str(item["remote_doctype"])[:140] if item.get("remote_doctype") else None),
					(str(item["remote_docname"])[:140] if item.get("remote_docname") else None),
					(
						str(item["consolidated_sales_invoice"])[:140]
						if item.get("consolidated_sales_invoice")
						else None
					),
					err_summary,
					changed_at,
				]
			)

		frappe.db.sql(
			f"""
			INSERT INTO {STATUS_CHANGE_TABLE} (
				`branch_id`,
				`cursor_seq`,
				`event_id`,
				`status`,
				`remote_doctype`,
				`remote_docname`,
				`consolidated_sales_invoice`,
				`error_summary`,
				`changed_at`
			)
			VALUES {", ".join(values_sql)}
			""",
			tuple(params),
		)
		inserted += len(branch_items)

	return inserted


def pull_branch_status_changes(
	branch_id: str,
	*,
	after_cursor: int = 0,
	limit: int = DEFAULT_STATUS_PAGE_LIMIT,
) -> dict[str, Any]:
	"""Return an isolated paginated slice of committed Cloud status changes for `branch_id`."""
	clamped_limit = max(1, min(MAX_STATUS_PAGE_LIMIT, int(limit)))
	cursor_start = max(0, int(after_cursor))

	cursor_meta = frappe.db.sql(
		f"""
		SELECT `last_seq`, `min_retained_seq`
		FROM {BRANCH_CURSOR_TABLE}
		WHERE `branch_id` = %s
		LIMIT 1
		""",
		(branch_id,),
		as_dict=True,
	)
	min_retained = int(cursor_meta[0]["min_retained_seq"] or 0) if cursor_meta else 0
	latest_seq = int(cursor_meta[0]["last_seq"] or 0) if cursor_meta else 0

	rows = frappe.db.sql(
		f"""
		SELECT
			`branch_id`,
			`cursor_seq`,
			`event_id`,
			`status`,
			`remote_doctype`,
			`remote_docname`,
			`consolidated_sales_invoice`,
			`error_summary`,
			`changed_at`
		FROM {STATUS_CHANGE_TABLE}
		WHERE `branch_id` = %s
		  AND `cursor_seq` > %s
		ORDER BY `cursor_seq` ASC
		LIMIT %s
		""",
		(branch_id, cursor_start, clamped_limit + 1),
		as_dict=True,
	)

	has_more = len(rows) > clamped_limit
	page_rows = rows[:clamped_limit]

	changes: list[dict[str, Any]] = []
	for r in page_rows:
		changed_at = r.get("changed_at")
		changes.append(
			{
				"cursor_seq": int(r["cursor_seq"]),
				"branch_id": r["branch_id"],
				"event_id": r["event_id"],
				"status": r["status"],
				"remote_doctype": r.get("remote_doctype"),
				"remote_docname": r.get("remote_docname"),
				"consolidated_sales_invoice": r.get("consolidated_sales_invoice"),
				"error_summary": redact_sensitive_text(r.get("error_summary"), max_len=500),
				"changed_at": changed_at.isoformat(sep=" ") if isinstance(changed_at, datetime) else str(changed_at),
			}
		)

	next_cursor = int(changes[-1]["cursor_seq"]) if changes else cursor_start
	return {
		"status": "OK",
		"branch_id": branch_id,
		"cursor_start": cursor_start,
		"next_cursor": next_cursor,
		"latest_cursor": latest_seq,
		"min_retained_seq": min_retained,
		"cursor_gap_detected": bool(min_retained and cursor_start < min_retained),
		"has_more": has_more,
		"changes": changes,
	}


def handle_get_branch_status_updates_request() -> dict[str, Any]:
	"""Authenticated Cloud HTTP endpoint handler for branch status polling."""
	from jk_sync.sync.stage1 import _authenticate_branch_request, _set_http_status

	request = getattr(frappe, "request", None)
	if request is None:
		_set_http_status(400)
		return {
			"status": "REJECTED",
			"error_code": "MISSING_REQUEST",
			"message": "HTTP request context is missing.",
		}

	raw_body = request.get_data() or b""
	branch_id, auth_error = _authenticate_branch_request(request.headers, raw_body)
	if auth_error is not None or not branch_id:
		return auth_error  # type: ignore[return-value]

	try:
		body = json.loads(raw_body.decode("utf-8")) if raw_body else {}
	except Exception:
		_set_http_status(400)
		return {
			"status": "REJECTED",
			"error_code": "INVALID_JSON",
			"message": "Request body must be valid JSON.",
		}

	if not isinstance(body, dict):
		_set_http_status(400)
		return {
			"status": "REJECTED",
			"error_code": "INVALID_PAYLOAD",
			"message": "Request payload must be a JSON object.",
		}

	req_branch = body.get("branch_id")
	if req_branch is not None and str(req_branch).strip() != branch_id:
		_set_http_status(403)
		return {
			"status": "REJECTED",
			"error_code": "BRANCH_ID_MISMATCH",
			"message": f"Requested branch '{req_branch}' does not match authenticated branch '{branch_id}'.",
		}

	raw_cursor = body.get("after_cursor", 0)
	if isinstance(raw_cursor, bool) or not isinstance(raw_cursor, int) or raw_cursor < 0:
		_set_http_status(400)
		return {
			"status": "REJECTED",
			"error_code": "INVALID_CURSOR",
			"message": "Field 'after_cursor' must be a non-negative integer.",
		}

	raw_limit = body.get("limit", DEFAULT_STATUS_PAGE_LIMIT)
	limit = int(raw_limit) if isinstance(raw_limit, int) and not isinstance(raw_limit, bool) else DEFAULT_STATUS_PAGE_LIMIT

	_set_http_status(200)
	return pull_branch_status_changes(branch_id, after_cursor=raw_cursor, limit=limit)


def _map_cloud_status_to_outbox(
	cloud_status: str,
	cur_local_status: str,
	err_summary: str | None,
) -> tuple[str, str | None]:
	"""Map Cloud status change to local Outbox status while preserving monotonic terminal states."""
	# Terminal PROCESSED is strictly immutable against older non-terminal replays
	if cur_local_status == "PROCESSED" and cloud_status != "PROCESSED":
		return "PROCESSED", None

	if cloud_status == "PROCESSED":
		return "PROCESSED", None
	if cloud_status == "BLOCKED_BY_DEPENDENCY":
		return "BLOCKED_CLOUD", "DEPENDENCY_BLOCKED"
	if cloud_status in ("DEAD_LETTER", "PERMANENT_FAILED"):
		return "DEAD_LETTER_CLOUD", "CLOUD_DEAD_LETTER"
	if cloud_status in ("RETRY_WAIT", "STAGE2_RETRY_WAIT", "STAGE3_RETRY_WAIT"):
		return "SENT_AWAITING_PROCESSING", f"CLOUD_{cloud_status}"
	if cloud_status in (
		"RECEIVED",
		"PROCESSING",
		"STAGE2_PROCESSING",
		"STAGE2_DONE",
		"STAGE3_PROCESSING",
		"STAGE3_DONE",
	):
		return "SENT_AWAITING_PROCESSING", None

	return cur_local_status or "SENT_AWAITING_PROCESSING", (
		"CLOUD_FEEDBACK_NOTE" if err_summary else None
	)


def apply_status_change_page_in_tx(
	changes: list[dict[str, Any]],
	*,
	branch_id: str,
	next_cursor: int | None = None,
	update_cursor: bool = True,
) -> dict[str, int]:
	"""Idempotently apply one Cloud status-change page to local Outbox & commit `last_status_cursor`."""
	stats = {"applied": 0, "skipped_unknown": 0, "skipped_stale": 0, "cursor_updated": 0}

	filtered = [
		c
		for c in changes
		if isinstance(c, dict)
		and c.get("event_id")
		and (not c.get("branch_id") or str(c["branch_id"]).strip() == branch_id)
	]

	if update_cursor and next_cursor is not None:
		_ensure_branch_cursor_lock_row()

	with strict_sync_transaction(max_statement_time=20, idle_tx_timeout=40):
		if filtered:
			event_ids = sorted({str(c["event_id"]) for c in filtered})
			placeholders = ", ".join(["%s"] * len(event_ids))
			locked_rows = frappe.db.sql(
				f"""
				SELECT name, event_id, status, cloud_status, completed_at,
				       cloud_docname, consolidated_sales_invoice, error_category,
				       last_error_summary, error_history, error_log, fence_version
				FROM {OUTBOX_TABLE} USE INDEX (PRIMARY)
				WHERE name IN ({placeholders})
				ORDER BY name ASC
				FOR UPDATE
				""",
				tuple(event_ids),
				as_dict=True,
			)
			by_name = {r["name"]: r for r in locked_rows}

			# Sort chronologically by cursor_seq ASC within each event_id
			ordered_changes = sorted(filtered, key=lambda c: int(c.get("cursor_seq") or 0))
			for change in ordered_changes:
				eid = str(change["event_id"])
				row = by_name.get(eid)
				if not row:
					stats["skipped_unknown"] += 1
					continue

				cloud_st = str(change.get("status") or "").strip()
				if not cloud_st:
					continue

				cur_status = row.get("status") or "PENDING"
				changed_dt = _coerce_dt(change.get("changed_at"))
				raw_err = redact_sensitive_text(change.get("error_summary"), max_len=500)
				new_local_status, err_cat = _map_cloud_status_to_outbox(cloud_st, cur_status, raw_err)

				if cur_status == "PROCESSED" and cloud_st != "PROCESSED":
					stats["skipped_stale"] += 1
					continue

				new_cloud_doc = change.get("remote_docname") or row.get("cloud_docname")
				new_cons_inv = change.get("consolidated_sales_invoice") or row.get("consolidated_sales_invoice")
				completed_at = changed_dt if new_local_status == "PROCESSED" else row.get("completed_at")

				if new_local_status in ("PROCESSED", "SENT_AWAITING_PROCESSING") and not err_cat:
					next_err_cat = None
					next_err_sum = None
					next_err_log = row.get("error_log") if cur_status == "DEAD_LETTER_CLOUD" else None
				else:
					next_err_cat = err_cat
					next_err_sum = raw_err or row.get("last_error_summary")
					next_err_log = raw_err or row.get("error_log")

				new_hist = append_error_history(
					row.get("error_history"),
					ts=changed_dt,
					action=f"CLOUD_STATUS_{cloud_st}",
					prev_status=cur_status,
					new_status=new_local_status,
					error_category=next_err_cat,
					actor="status_feed_poller",
					summary=next_err_sum or (f"cloud_doc={new_cloud_doc}" if new_cloud_doc else cloud_st),
				)

				frappe.db.sql(
					f"""
					UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
					SET status = %s,
					    cloud_status = %s,
					    cloud_docname = %s,
					    consolidated_sales_invoice = %s,
					    completed_at = %s,
					    error_category = %s,
					    last_error_summary = %s,
					    error_history = %s,
					    error_log = %s,
					    locked_by = NULL,
					    claim_token = NULL,
					    locked_at = NULL,
					    lease_expires_at = NULL,
					    fence_version = COALESCE(fence_version, 0) + 1
					WHERE name = %s
					""",
					(
						new_local_status,
						cloud_st[:64],
						new_cloud_doc,
						new_cons_inv,
						completed_at,
						next_err_cat,
						next_err_sum,
						new_hist,
						next_err_log,
						eid,
					),
				)
				row["status"] = new_local_status
				row["cloud_status"] = cloud_st
				row["cloud_docname"] = new_cloud_doc
				row["consolidated_sales_invoice"] = new_cons_inv
				row["completed_at"] = completed_at
				row["error_history"] = new_hist
				stats["applied"] += 1

		if update_cursor and next_cursor is not None:
			stats["cursor_updated"] = set_local_status_cursor_in_tx(int(next_cursor), min_only=True)

	return stats


def _format_poll_state_marker(
	*,
	state: str,
	streak: int,
	category: str,
	events_count: int,
	cursor: int,
	gap_detected: bool,
	msg: str | None = None,
) -> str:
	"""Serialize compact redacted poll telemetry fitting cleanly in 150 chars as valid JSON."""
	clean_msg = redact_sensitive_text(msg, max_len=60) or ""
	while True:
		payload = json.dumps(
			{
				"s": str(state)[:24],
				"k": int(streak),
				"c": str(category)[:24],
				"e": int(events_count),
				"cur": int(cursor),
				"g": 1 if gap_detected else 0,
				"m": clean_msg,
			},
			separators=(",", ":"),
		)
		if len(payload) <= 150 or not clean_msg:
			return payload[:150]
		clean_msg = clean_msg[:-8] if len(clean_msg) > 8 else ""


def _read_poll_failure_streak() -> int:
	marker = get_runtime_marker(MARKER_STATUS_POLL_STATE)
	if not marker or not marker.get("detail"):
		return 0
	try:
		parsed = json.loads(marker["detail"])
		if isinstance(parsed, dict):
			return max(0, int(parsed.get("k") or 0))
	except Exception:
		pass
	return 0


def _record_status_poll_telemetry(
	*,
	ok: bool,
	state: str,
	category: str,
	branch_id: str,
	events_count: int = 0,
	cursor: int = 0,
	gap_detected: bool = False,
	error_summary: str | None = None,
) -> None:
	"""Persist non-sensitive poll telemetry for both successful and failed polls."""
	try:
		prev_streak = _read_poll_failure_streak()
		next_streak = 0 if ok else (prev_streak + 1)
		detail = _format_poll_state_marker(
			state=state,
			streak=next_streak,
			category=category,
			events_count=events_count,
			cursor=cursor,
			gap_detected=gap_detected,
			msg=error_summary,
		)
		record_runtime_marker(MARKER_STATUS_POLL_STATE, detail)
		if ok:
			record_runtime_marker(MARKER_STATUS_POLL_LAST, f"cursor={cursor}|events={events_count}")
			record_runtime_marker(MARKER_CLOUD_LAST_COMM, branch_id)
			if not gap_detected:
				frappe.db.sql(
					f"DELETE FROM {RUNTIME_LOCK_TABLE} WHERE `lock_name` = %s",
					(MARKER_STATUS_POLL_GAP,),
				)
		elif gap_detected:
			record_runtime_marker(
				MARKER_STATUS_POLL_GAP,
				redact_sensitive_text(error_summary or f"cursor={cursor}", max_len=140),
			)
		frappe.db.commit()
	except Exception:
		try:
			frappe.db.rollback()
		except Exception:
			pass


def reconcile_branch_outbox_events(
	branch_id: str,
	event_ids: list[str] | tuple[str, ...],
) -> dict[str, Any]:
	"""Cloud-side branch-isolated authoritative state lookup for missed status history."""
	clean_ids: list[str] = []
	seen: set[str] = set()
	for raw in event_ids:
		eid = str(raw or "").strip()
		if eid and len(eid) <= 140 and eid not in seen:
			seen.add(eid)
			clean_ids.append(eid)
		if len(clean_ids) >= RECONCILE_PAGE_LIMIT:
			break

	# Read jk_sync_branch_cursor BEFORE querying Inbox so snapshot_cursor is safe as next poll start
	cursor_meta = frappe.db.sql(
		f"""
		SELECT `last_seq`, `min_retained_seq`
		FROM {BRANCH_CURSOR_TABLE}
		WHERE `branch_id` = %s
		LIMIT 1
		""",
		(branch_id,),
		as_dict=True,
	)
	snapshot_cursor = int(cursor_meta[0]["last_seq"] or 0) if cursor_meta else 0
	min_retained = int(cursor_meta[0]["min_retained_seq"] or 0) if cursor_meta else 0

	by_id: dict[str, dict[str, Any]] = {}
	if clean_ids:
		ph = ", ".join(["%s"] * len(clean_ids))
		rows = frappe.db.sql(
			f"""
			SELECT
				`event_id`,
				`status`,
				`remote_doctype`,
				`remote_docname`,
				`consolidated_sales_invoice`,
				`processed_at`,
				`error_category`,
				`last_error_summary`,
				`blocked_reason_summary`,
				`modified`
			FROM {INBOX_TABLE} USE INDEX (PRIMARY)
			WHERE `branch_id` = %s
			  AND `event_id` IN ({ph})
			""",
			(branch_id, *clean_ids),
			as_dict=True,
		)
		for row in rows:
			by_id[str(row["event_id"])] = row

	states: list[dict[str, Any]] = []
	for eid in clean_ids:
		r = by_id.get(eid)
		if not r:
			states.append({"event_id": eid, "found": False})
			continue
		err_txt = r.get("last_error_summary") or r.get("blocked_reason_summary")
		changed_ts = r.get("processed_at") or r.get("modified")
		states.append(
			{
				"event_id": eid,
				"found": True,
				"status": r["status"],
				"remote_doctype": r.get("remote_doctype"),
				"remote_docname": r.get("remote_docname"),
				"consolidated_sales_invoice": r.get("consolidated_sales_invoice"),
				"error_category": r.get("error_category"),
				"error_summary": redact_sensitive_text(err_txt, max_len=500),
				"changed_at": changed_ts.isoformat(sep=" ") if isinstance(changed_ts, datetime) else str(changed_ts or ""),
			}
		)

	return {
		"status": "OK",
		"branch_id": branch_id,
		"snapshot_cursor": snapshot_cursor,
		"min_retained_seq": min_retained,
		"states": states,
	}


def handle_reconcile_branch_outbox_states_request() -> dict[str, Any]:
	"""Authenticated Cloud HTTP endpoint for cursor-gap outbox state reconciliation."""
	from jk_sync.sync.stage1 import _authenticate_branch_request, _set_http_status

	request = getattr(frappe, "request", None)
	if request is None:
		_set_http_status(400)
		return {
			"status": "REJECTED",
			"error_code": "MISSING_REQUEST",
			"message": "HTTP request context is missing.",
		}

	raw_body = request.get_data() or b""
	branch_id, auth_error = _authenticate_branch_request(request.headers, raw_body)
	if auth_error is not None or not branch_id:
		return auth_error  # type: ignore[return-value]

	try:
		body = json.loads(raw_body.decode("utf-8")) if raw_body else {}
	except Exception:
		_set_http_status(400)
		return {"status": "REJECTED", "error_code": "INVALID_JSON", "message": "Request body must be valid JSON."}

	if not isinstance(body, dict):
		_set_http_status(400)
		return {"status": "REJECTED", "error_code": "INVALID_PAYLOAD", "message": "Payload must be a JSON object."}

	req_branch = body.get("branch_id")
	if req_branch is not None and str(req_branch).strip() != branch_id:
		_set_http_status(403)
		return {
			"status": "REJECTED",
			"error_code": "BRANCH_ID_MISMATCH",
			"message": f"Requested branch '{req_branch}' does not match authenticated branch '{branch_id}'.",
		}

	event_ids = body.get("event_ids")
	if not isinstance(event_ids, list) or len(event_ids) > RECONCILE_PAGE_LIMIT:
		_set_http_status(400)
		return {
			"status": "REJECTED",
			"error_code": "INVALID_EVENT_IDS",
			"message": f"Field 'event_ids' must be a list of at most {RECONCILE_PAGE_LIMIT} event IDs.",
		}

	_set_http_status(200)
	return reconcile_branch_outbox_events(branch_id, event_ids)


def _apply_reconciled_outbox_states_in_tx(
	states: list[dict[str, Any]],
	*,
	branch_id: str,
) -> dict[str, int]:
	"""Apply authoritative Cloud Inbox states to local Outbox rows inside strict_sync_transaction."""
	stats = {"updated": 0, "skipped_terminal": 0, "reset_missing": 0}
	if not states:
		return stats

	by_id = {str(s["event_id"]): s for s in states if isinstance(s, dict) and s.get("event_id")}
	if not by_id:
		return stats

	ordered_ids = sorted(by_id.keys())
	ph = ", ".join(["%s"] * len(ordered_ids))
	with strict_sync_transaction(max_statement_time=20, idle_tx_timeout=40):
		locked_rows = frappe.db.sql(
			f"""
			SELECT name, event_id, status, cloud_status, completed_at,
			       cloud_docname, consolidated_sales_invoice, error_category,
			       last_error_summary, error_history, error_log, fence_version
			FROM {OUTBOX_TABLE} USE INDEX (PRIMARY)
			WHERE name IN ({ph})
			ORDER BY name ASC
			FOR UPDATE
			""",
			tuple(ordered_ids),
			as_dict=True,
		)
		now_dt = _coerce_dt(None)
		for row in locked_rows:
			eid = str(row["name"])
			cur_status = str(row.get("status") or "PENDING")
			# Never downgrade terminal Outbox records
			if cur_status in ("PROCESSED", "SUCCESS", "PERMANENT_FAILED"):
				stats["skipped_terminal"] += 1
				continue

			st = by_id.get(eid)
			if not st:
				continue

			if not st.get("found"):
				# Only rescue rows believing Cloud accepted them (`SENT_AWAITING_PROCESSING`) if missing on Cloud
				if cur_status == "SENT_AWAITING_PROCESSING":
					err_msg = "Cloud Inbox record missing during cursor-gap reconciliation; requeued for delivery."
					new_hist = append_error_history(
						row.get("error_history"),
						ts=now_dt,
						action="CURSOR_GAP_MISSING_RETRY",
						prev_status=cur_status,
						new_status="RETRY_SEND",
						error_category="CLOUD_INBOX_MISSING",
						actor="status_gap_reconciler",
						summary=err_msg,
					)
					frappe.db.sql(
						f"""
						UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
						SET status = 'RETRY_SEND',
						    cloud_status = NULL,
						    error_category = 'CLOUD_INBOX_MISSING',
						    last_error_summary = %s,
						    error_history = %s,
						    next_retry_at = %s,
						    locked_by = NULL,
						    claim_token = NULL,
						    locked_at = NULL,
						    lease_expires_at = NULL,
						    fence_version = COALESCE(fence_version, 0) + 1
						WHERE name = %s
						""",
						(err_msg, new_hist, now_dt, eid),
					)
					stats["reset_missing"] += 1
				continue

			cloud_st = str(st.get("status") or "").strip()
			if not cloud_st:
				continue
			raw_err = redact_sensitive_text(st.get("error_summary"), max_len=500)
			new_local_status, err_cat = _map_cloud_status_to_outbox(cloud_st, cur_status, raw_err)
			changed_dt = _coerce_dt(st.get("changed_at"))
			new_cloud_doc = st.get("remote_docname") or row.get("cloud_docname")
			new_cons_inv = st.get("consolidated_sales_invoice") or row.get("consolidated_sales_invoice")
			completed_at = changed_dt if new_local_status == "PROCESSED" else row.get("completed_at")

			if new_local_status in ("PROCESSED", "SENT_AWAITING_PROCESSING") and not err_cat:
				next_err_cat = None
				next_err_sum = None
				next_err_log = row.get("error_log") if cur_status == "DEAD_LETTER_CLOUD" else None
			else:
				next_err_cat = err_cat
				next_err_sum = raw_err or row.get("last_error_summary")
				next_err_log = raw_err or row.get("error_log")

			new_hist = append_error_history(
				row.get("error_history"),
				ts=now_dt,
				action=f"CURSOR_GAP_RECONCILE_{cloud_st}",
				prev_status=cur_status,
				new_status=new_local_status,
				error_category=next_err_cat,
				actor="status_gap_reconciler",
				summary=next_err_sum or (f"cloud_doc={new_cloud_doc}" if new_cloud_doc else cloud_st),
			)
			frappe.db.sql(
				f"""
				UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
				SET status = %s,
				    cloud_status = %s,
				    cloud_docname = %s,
				    consolidated_sales_invoice = %s,
				    completed_at = %s,
				    error_category = %s,
				    last_error_summary = %s,
				    error_history = %s,
				    error_log = %s,
				    locked_by = NULL,
				    claim_token = NULL,
				    locked_at = NULL,
				    lease_expires_at = NULL,
				    fence_version = COALESCE(fence_version, 0) + 1
				WHERE name = %s
				""",
				(
					new_local_status,
					cloud_st[:64],
					new_cloud_doc,
					new_cons_inv,
					completed_at,
					next_err_cat,
					next_err_sum,
					new_hist,
					next_err_log,
					eid,
				),
			)
			stats["updated"] += 1

	return stats


def reconcile_outbox_after_cursor_gap(
	config: dict[str, Any],
	*,
	min_retained_seq: int = 0,
	latest_cursor: int = 0,
	session: requests.Session | None = None,
	connect_timeout: float = 5.0,
	read_timeout: float = 30.0,
	max_rounds: int = 100,
) -> dict[str, Any]:
	"""Reconcile all unresolved local Outbox events against Cloud Inbox before advancing a gapped cursor."""
	from jk_sync.sync.outbox import compute_outbox_signature

	branch_id = config["branch_id"]
	reconcile_url = config["cloud_url"].rstrip("/") + "/api/method/jk_sync.api.receiver.reconcile_branch_outbox_states"
	last_name = ""
	status_ph = ", ".join(["%s"] * len(RECONCILE_UNRESOLVED_OUTBOX_STATUSES))

	owns_session = session is None
	http_session = session or requests.Session()
	metrics: dict[str, Any] = {
		"ok": False,
		"reconciled": 0,
		"reset_missing": 0,
		"skipped_terminal": 0,
		"repaired_cursor": int(min_retained_seq or 0),
		"error_category": None,
		"error": None,
	}
	snapshot_cursors: list[int] = []

	try:
		for _ in range(max(1, int(max_rounds))):
			cand_rows = frappe.db.sql(
				f"""
				SELECT `name`
				FROM {OUTBOX_TABLE} USE INDEX (PRIMARY)
				WHERE `branch_id` = %s
				  AND `status` IN ({status_ph})
				  AND `name` > %s
				ORDER BY `name` ASC
				LIMIT %s
				""",
				(branch_id, *RECONCILE_UNRESOLVED_OUTBOX_STATUSES, last_name, RECONCILE_PAGE_LIMIT),
			)
			batch_ids = [str(r[0]) for r in cand_rows] if cand_rows else []
			if not batch_ids:
				break
			last_name = batch_ids[-1]

			payload_bytes = json.dumps(
				{"branch_id": branch_id, "event_ids": batch_ids},
				separators=(",", ":"),
			).encode("utf-8")
			ts_str = str(int(time.time()))
			sig = compute_outbox_signature(branch_id, ts_str, payload_bytes, config["api_secret"])
			headers = {
				"X-Branch-ID": branch_id,
				"X-Timestamp": ts_str,
				"X-Signature": sig,
				"Content-Type": "application/json",
			}
			try:
				resp = http_session.post(
					reconcile_url,
					data=payload_bytes,
					headers=headers,
					timeout=(float(connect_timeout), float(read_timeout)),
				)
			except requests.exceptions.RequestException as exc:
				metrics["error_category"] = "NETWORK_ERROR"
				metrics["error"] = redact_sensitive_text(str(exc), max_len=200)
				return metrics

			code = int(getattr(resp, "status_code", 0) or 0)
			if code in (401, 403):
				metrics["error_category"] = "AUTH_ERROR"
				metrics["error"] = f"HTTP {code} during gap reconciliation"
				return metrics
			if code != 200:
				metrics["error_category"] = f"HTTP_{code}"
				metrics["error"] = f"HTTP {code} during gap reconciliation"
				return metrics

			try:
				raw = resp.json()
				env = raw.get("message") if isinstance(raw, dict) and isinstance(raw.get("message"), dict) else raw
			except Exception:
				metrics["error_category"] = "INVALID_RESPONSE"
				metrics["error"] = "Malformed JSON during gap reconciliation"
				return metrics

			if not isinstance(env, dict) or env.get("status") != "OK" or not isinstance(env.get("states"), list):
				metrics["error_category"] = "INVALID_RESPONSE"
				metrics["error"] = "Invalid envelope during gap reconciliation"
				return metrics

			if env.get("snapshot_cursor") is not None:
				snapshot_cursors.append(int(env["snapshot_cursor"]))

			apply_res = _apply_reconciled_outbox_states_in_tx(env["states"], branch_id=branch_id)
			metrics["reconciled"] += apply_res["updated"]
			metrics["reset_missing"] += apply_res["reset_missing"]
			metrics["skipped_terminal"] += apply_res["skipped_terminal"]

			if len(batch_ids) < RECONCILE_PAGE_LIMIT:
				break
		else:
			metrics["error_category"] = "RECONCILE_ROUND_CAP"
			metrics["error"] = "Max gap reconciliation rounds reached before completion"
			return metrics

		# Use minimum Cloud snapshot_cursor taken before reading Inbox so any concurrent updates >= min_retained_seq are re-polled
		if snapshot_cursors:
			target_cursor = max(int(min_retained_seq or 0), min(snapshot_cursors))
		else:
			target_cursor = max(int(min_retained_seq or 0), 0)

		_ensure_branch_cursor_lock_row()
		with strict_sync_transaction(max_statement_time=15, idle_tx_timeout=30):
			persisted = set_local_status_cursor_in_tx(target_cursor, min_only=True)

		metrics["ok"] = True
		metrics["repaired_cursor"] = int(persisted)
		return metrics
	finally:
		if owns_session:
			http_session.close()


def poll_branch_status_feedback(
	*,
	page_limit: int = DEFAULT_STATUS_PAGE_LIMIT,
	max_pages: int = 20,
	session: requests.Session | None = None,
	connect_timeout: float = 5.0,
	read_timeout: float = 30.0,
) -> dict[str, Any]:
	"""Poll paginated Cloud status updates from `last_status_cursor`, recover gaps, and record telemetry."""
	from jk_sync.sync.outbox import compute_outbox_signature, get_sync_config_snapshot

	config = get_sync_config_snapshot()
	start_cursor = max(get_local_status_cursor(), int(config.get("last_status_cursor") or 0))
	metrics: dict[str, Any] = {
		"skipped": False,
		"aborted_reason": None,
		"pages": 0,
		"fetched": 0,
		"applied": 0,
		"skipped_stale": 0,
		"skipped_unknown": 0,
		"start_cursor": start_cursor,
		"end_cursor": start_cursor,
		"cursor_gap_detected": False,
		"gap_reconciled": 0,
	}
	if cint(config["is_cloud"]) == 1:
		metrics["skipped"] = True
		metrics["aborted_reason"] = "IS_CLOUD_SERVER"
		return metrics

	if not config["branch_id"] or not config["cloud_url"] or not config["api_secret"]:
		metrics["aborted_reason"] = "INCOMPLETE_CONFIG"
		_record_status_poll_telemetry(
			ok=False,
			state="ERROR",
			category="INCOMPLETE_CONFIG",
			branch_id=config.get("branch_id") or "",
			cursor=start_cursor,
			error_summary="Branch Sync Config missing branch_id, cloud_url, or api_secret",
		)
		return metrics

	cursor = start_cursor
	clamped_limit = max(1, min(MAX_STATUS_PAGE_LIMIT, int(page_limit)))
	url = config["cloud_url"].rstrip("/") + "/api/method/jk_sync.api.receiver.get_branch_status_updates"
	branch_id = config["branch_id"]

	owns_session = session is None
	http_session = session or requests.Session()
	gap_reconciled_this_run = False
	try:
		for _page in range(max(1, int(max_pages))):
			payload_bytes = json.dumps(
				{"branch_id": branch_id, "after_cursor": cursor, "limit": clamped_limit},
				separators=(",", ":"),
			).encode("utf-8")
			ts_str = str(int(time.time()))
			sig = compute_outbox_signature(branch_id, ts_str, payload_bytes, config["api_secret"])
			headers = {
				"X-Branch-ID": branch_id,
				"X-Timestamp": ts_str,
				"X-Signature": sig,
				"Content-Type": "application/json",
			}

			try:
				resp = http_session.post(
					url,
					data=payload_bytes,
					headers=headers,
					timeout=(float(connect_timeout), float(read_timeout)),
				)
			except requests.exceptions.RequestException as exc:
				metrics["aborted_reason"] = "NETWORK_ERROR"
				err_txt = redact_sensitive_text(f"Status poll failed: {exc}") or "Network error"
				frappe.log_error(title="Status Feedback Poll Network Error", message=err_txt)
				_record_status_poll_telemetry(
					ok=False,
					state="NETWORK_FAILURE",
					category="NETWORK_ERROR",
					branch_id=branch_id,
					cursor=cursor,
					error_summary=err_txt,
				)
				break

			status_code = int(getattr(resp, "status_code", 0) or 0)
			try:
				raw_json = resp.json()
				envelope = raw_json.get("message") if isinstance(raw_json, dict) and isinstance(raw_json.get("message"), dict) else raw_json
			except Exception:
				raw_json = None
				envelope = None

			if status_code != 200:
				err_code = str(envelope.get("error_code") or "") if isinstance(envelope, dict) else ""
				err_msg = redact_sensitive_text(
					(envelope.get("message") if isinstance(envelope, dict) else None) or f"HTTP {status_code}",
					max_len=200,
				)
				if status_code in (401, 403) and err_code != "NOT_CLOUD_SERVER":
					cat = "AUTH_ERROR"
					st_label = "AUTH_FAILURE"
				elif status_code == 400 and err_code == "INVALID_CURSOR":
					cat = "INVALID_CURSOR"
					st_label = "INVALID_CURSOR"
				else:
					cat = f"HTTP_{status_code}"
					st_label = "ERROR"
				metrics["aborted_reason"] = err_code or f"HTTP_{status_code}"
				_record_status_poll_telemetry(
					ok=False,
					state=st_label,
					category=cat,
					branch_id=branch_id,
					cursor=cursor,
					error_summary=err_msg,
				)
				break

			if not isinstance(envelope, dict) or envelope.get("status") != "OK" or not isinstance(envelope.get("changes"), list):
				metrics["aborted_reason"] = "INVALID_ENVELOPE" if envelope is not None else "MALFORMED_RESPONSE"
				_record_status_poll_telemetry(
					ok=False,
					state="ERROR",
					category="INVALID_RESPONSE",
					branch_id=branch_id,
					cursor=cursor,
					error_summary=metrics["aborted_reason"],
				)
				break

			metrics["pages"] += 1
			if envelope.get("cursor_gap_detected") and not gap_reconciled_this_run:
				metrics["cursor_gap_detected"] = True
				min_ret = int(envelope.get("min_retained_seq") or 0)
				latest_cur = int(envelope.get("latest_cursor") or 0)
				rec = reconcile_outbox_after_cursor_gap(
					config,
					min_retained_seq=min_ret,
					latest_cursor=latest_cur,
					session=http_session,
					connect_timeout=connect_timeout,
					read_timeout=read_timeout,
				)
				if not rec.get("ok"):
					metrics["aborted_reason"] = "CURSOR_GAP_RECONCILE_FAILED"
					_record_status_poll_telemetry(
						ok=False,
						state="CURSOR_GAP",
						category=rec.get("error_category") or "CURSOR_GAP",
						branch_id=branch_id,
						cursor=cursor,
						gap_detected=True,
						error_summary=rec.get("error") or f"Cursor {cursor} < Cloud min_retained_seq {min_ret}",
					)
					break
				gap_reconciled_this_run = True
				metrics["gap_reconciled"] += int(rec.get("reconciled") or 0) + int(rec.get("reset_missing") or 0)
				cursor = int(rec["repaired_cursor"])
				metrics["end_cursor"] = cursor
				# Re-poll cleanly starting from repaired cursor so retained events > min_retained_seq aren't skipped
				continue

			changes = envelope["changes"]
			metrics["fetched"] += len(changes)

			next_cursor = int(envelope.get("next_cursor") if envelope.get("next_cursor") is not None else cursor)
			if not changes:
				_record_status_poll_telemetry(
					ok=True,
					state="HEALTHY_WITH_EVENTS" if metrics["applied"] > 0 else "HEALTHY_IDLE",
					category="OK",
					branch_id=branch_id,
					events_count=metrics["fetched"],
					cursor=cursor,
					gap_detected=False,
				)
				break

			apply_res = apply_status_change_page_in_tx(
				changes,
				branch_id=branch_id,
				next_cursor=next_cursor,
				update_cursor=True,
			)
			metrics["applied"] += apply_res["applied"]
			metrics["skipped_stale"] += apply_res["skipped_stale"]
			metrics["skipped_unknown"] += apply_res["skipped_unknown"]
			cursor = int(apply_res["cursor_updated"] or next_cursor)
			metrics["end_cursor"] = cursor

			_record_status_poll_telemetry(
				ok=True,
				state="HEALTHY_WITH_EVENTS",
				category="OK",
				branch_id=branch_id,
				events_count=metrics["fetched"],
				cursor=cursor,
				gap_detected=False,
			)

			if not envelope.get("has_more"):
				break
	except Exception as exc:
		metrics["aborted_reason"] = metrics["aborted_reason"] or f"UNEXPECTED:{type(exc).__name__}"
		_record_status_poll_telemetry(
			ok=False,
			state="ERROR",
			category="UNEXPECTED_ERROR",
			branch_id=branch_id,
			cursor=cursor,
			error_summary=redact_sensitive_text(str(exc), max_len=200),
		)
		raise
	finally:
		if owns_session:
			http_session.close()

	return metrics
