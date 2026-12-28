"""Cloud-to-Local Master Data & Stock Sync Monitoring APIs (Cloud & Branch)."""

from __future__ import annotations

import math
from datetime import datetime, timedelta
from typing import Any

import frappe
from frappe.utils import cint, now_datetime

from jk_sync.sync.dashboard_api import (
	_clean_page_params,
	_coerce_dt,
	_parse_filters,
	_parse_time_range,
)
from jk_sync.sync.heartbeat import check_redis_and_db_health, inspect_worker_health
from jk_sync.sync.master_registry import (
	MASTER_MONITOR_DOCTYPES as MASTER_SYNC_DOCTYPES,
	SINGLE_SCHEMAS,
	get_authoritative_permissions_summary,
	get_bootstrap_progress_summary,
)
from jk_sync.sync.monitoring import _age_seconds, _iso_dt
from jk_sync.sync.runtime_locks import redact_sensitive_text

KEY_INVENTORY_DOCTYPES: tuple[str, ...] = (
	"Company",
	"Account",
	"Warehouse",
	"Item",
	"Item Group",
	"UOM",
	"Customer",
	"Price List",
	"Item Price",
	"POS Profile",
	"User",
	"Role Profile",
	"Module Profile",
	"Employee",
	"Shift Type",
	"Holiday List",
	"Custom DocPerm",
	"Custom Role",
	"User Permission",
	"Page",
	"Dashboard",
	"Workspace",
	"CEO Dashboard Access",
)


def _single_doctype_stats(dt: str, win_start: datetime | None = None, end_dt: datetime | None = None) -> tuple[int, int, Any]:
	"""Return (row_count, modified_in_range, last_modified_at) for an authoritative Single DocType."""
	total = 0
	in_range = 0
	latest = None
	try:
		row = frappe.db.sql(
			"SELECT `value` FROM `tabSingles` WHERE `doctype` = %s AND `field` = 'modified' LIMIT 1",
			(dt,),
		)
		if row and row[0] and row[0][0]:
			latest = _coerce_dt(row[0][0])
	except Exception:
		pass

	spec = SINGLE_SCHEMAS.get(dt) or {}
	for fieldname, tspec in (spec.get("tables") or {}).items():
		child_dt = tspec["child_doctype"]
		if not frappe.db.exists("DocType", child_dt):
			continue
		tbl = f"`tab{child_dt}`"
		total += int(
			frappe.db.sql(
				f"SELECT COUNT(*) FROM {tbl} WHERE `parent` = %s AND `parenttype` = %s AND `parentfield` = %s",
				(dt, dt, fieldname),
			)[0][0]
		)
		if win_start is not None and end_dt is not None:
			in_range += int(
				frappe.db.sql(
					f"SELECT COUNT(*) FROM {tbl} WHERE `parent` = %s AND `parenttype` = %s AND `parentfield` = %s AND `modified` >= %s AND `modified` <= %s",
					(dt, dt, fieldname, win_start, end_dt),
				)[0][0]
			)
		c_latest = frappe.db.sql(
			f"SELECT MAX(`modified`) FROM {tbl} WHERE `parent` = %s AND `parenttype` = %s AND `parentfield` = %s",
			(dt, dt, fieldname),
		)[0][0]
		c_dt = _coerce_dt(c_latest)
		if c_dt and (latest is None or c_dt > latest):
			latest = c_dt
	return total, in_range, latest


def _table_exists(table_name: str) -> bool:
	try:
		return bool(
			frappe.db.sql(
				"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
				(table_name,),
			)
		)
	except Exception:
		return False


def _scheduler_active() -> bool:
	try:
		from frappe.utils.scheduler import is_scheduler_inactive

		return not bool(is_scheduler_inactive())
	except Exception:
		return False


@frappe.whitelist()
def get_cloud_master_dashboard_data(filters: str | dict[str, Any] | None = None) -> dict[str, Any]:
	"""Return Cloud-side Cloud-to-Local master-data & stock sync monitoring telemetry."""
	if not (
		frappe.has_permission("Cloud Stock Sync Log", "read")
		or frappe.has_permission("Branch Sync Config", "read")
	):
		raise frappe.PermissionError("Not permitted to view Cloud Master Sync Monitor.")

	f = _parse_filters(filters)
	ref_now = now_datetime()
	if not isinstance(ref_now, datetime):
		ref_now = datetime.fromisoformat(str(ref_now).replace(" ", "T"))

	start_dt, end_dt, _bucket_min, range_label = _parse_time_range(f, ref_now)
	page, page_size = _clean_page_params(f)

	branch_filter = str(f.get("branch_id") or "").strip()
	stock_status_filter = str(f.get("stock_status") or "").strip().upper()
	doctype_filter = str(f.get("doctype") or f.get("reference_doctype") or "").strip()
	search_filter = str(f.get("search") or "").strip()

	infra = check_redis_and_db_health()
	scheduler_enabled = _scheduler_active()

	# 1. Per-branch poll status (Cloud Branch Master + jk_sync_cloud_master_poll + Cloud Stock counts)
	branches = frappe.db.sql(
		"SELECT `branch_id`, `is_active` FROM `tabCloud Branch Master` ORDER BY `branch_id` ASC",
		as_dict=True,
	)
	poll_rows: dict[str, dict[str, Any]] = {}
	if _table_exists("jk_sync_cloud_master_poll"):
		for pr in frappe.db.sql("SELECT * FROM `jk_sync_cloud_master_poll`", as_dict=True):
			poll_rows[str(pr["branch_id"])] = pr

	has_sync_status = frappe.db.has_column("Cloud Stock Sync Log", "sync_status")
	status_expr = (
		"COALESCE(NULLIF(`sync_status`, ''), CASE WHEN `is_synced` = 1 THEN 'ACKNOWLEDGED' ELSE 'PENDING' END)"
		if has_sync_status
		else "CASE WHEN `is_synced` = 1 THEN 'ACKNOWLEDGED' ELSE 'PENDING' END"
	)

	per_branch_stock: dict[str, dict[str, int]] = {}
	for sr in frappe.db.sql(
		f"""
		SELECT `branch_id`, {status_expr} AS `st`, COUNT(*) AS `cnt`
		FROM `tabCloud Stock Sync Log`
		GROUP BY `branch_id`, {status_expr}
		""",
		as_dict=True,
	):
		bmap = per_branch_stock.setdefault(str(sr["branch_id"]), {})
		bmap[str(sr["st"])] = int(sr["cnt"] or 0)

	all_branch_ids = sorted(
		{str(b["branch_id"]) for b in branches} | set(poll_rows.keys()) | set(per_branch_stock.keys())
	)
	branch_meta_map = {str(b["branch_id"]): cint(b.get("is_active", 1)) for b in branches}
	branch_polls: list[dict[str, Any]] = []
	stale_branches = 0
	for bid in all_branch_ids:
		pr = poll_rows.get(bid) or {}
		bstock = per_branch_stock.get(bid) or {}
		last_poll_dt = _coerce_dt(pr.get("last_poll_at"))
		poll_age = _age_seconds(last_poll_dt, ref_now) if last_poll_dt else None
		is_act = branch_meta_map.get(bid, 1)
		if is_act and poll_age is not None and poll_age > 300:
			stale_branches += 1
		branch_polls.append(
			{
				"branch_id": bid,
				"is_active": is_act,
				"last_poll_at": _iso_dt(last_poll_dt),
				"poll_age_seconds": poll_age,
				"branch_cursor_sent": pr.get("branch_cursor_sent"),
				"cloud_next_cursor": pr.get("cloud_next_cursor"),
				"master_records_sent": int(pr.get("master_records_sent") or 0),
				"stock_deltas_sent": int(pr.get("stock_deltas_sent") or 0),
				"rename_logs_sent": int(pr.get("rename_logs_sent") or 0),
				"last_status": pr.get("last_status") or ("NEVER_POLLED" if not pr else "SUCCESS"),
				"pending_stock": bstock.get("PENDING", 0),
				"fetched_stock": bstock.get("FETCHED", 0),
				"failed_stock": bstock.get("FAILED", 0),
				"acknowledged_stock": bstock.get("ACKNOWLEDGED", 0),
			}
		)

	# 2. Cloud Stock Sync Log Summary & Paginated Table
	stock_where_parts = ["1=1"]
	stock_params: list[Any] = []
	if branch_filter:
		stock_where_parts.append("`branch_id` = %s")
		stock_params.append(branch_filter)
	if start_dt is not None:
		stock_where_parts.append("`creation` >= %s")
		stock_params.append(start_dt)
	stock_where_parts.append("`creation` <= %s")
	stock_params.append(end_dt)

	base_stock_where = " AND ".join(stock_where_parts)
	stock_counts = {
		str(r["st"]): int(r["cnt"] or 0)
		for r in frappe.db.sql(
			f"SELECT {status_expr} AS `st`, COUNT(*) AS `cnt` FROM `tabCloud Stock Sync Log` WHERE {base_stock_where} GROUP BY {status_expr}",
			tuple(stock_params),
			as_dict=True,
		)
	}
	live_stock_counts = {
		str(r["st"]): int(r["cnt"] or 0)
		for r in frappe.db.sql(
			f"SELECT {status_expr} AS `st`, COUNT(*) AS `cnt` FROM `tabCloud Stock Sync Log` GROUP BY {status_expr}",
			as_dict=True,
		)
	}
	stock_summary = {
		"pending": live_stock_counts.get("PENDING", 0),
		"fetched": live_stock_counts.get("FETCHED", 0),
		"acknowledged": live_stock_counts.get("ACKNOWLEDGED", 0),
		"failed": live_stock_counts.get("FAILED", 0),
		"in_range_total": sum(stock_counts.values()),
	}

	tbl_parts = list(stock_where_parts)
	tbl_params = list(stock_params)
	if stock_status_filter:
		tbl_parts.append(f"{status_expr} = %s")
		tbl_params.append(stock_status_filter)
	if search_filter:
		like = f"%{search_filter}%"
		tbl_parts.append(
			"(`name` LIKE %s OR `item_code` LIKE %s OR `warehouse` LIKE %s OR `reference_name` LIKE %s OR `branch_id` LIKE %s)"
		)
		tbl_params.extend([like, like, like, like, like])

	tbl_where = " AND ".join(tbl_parts)
	total_stock_rows = int(
		frappe.db.sql(f"SELECT COUNT(*) FROM `tabCloud Stock Sync Log` WHERE {tbl_where}", tuple(tbl_params))[0][0]
	)
	offset = (page - 1) * page_size
	extra_cols = (
		", `last_fetched_at`, `acknowledged_at`, `local_stock_entry`, `retry_count`, `branch_error`"
		if has_sync_status
		else ", NULL AS `last_fetched_at`, NULL AS `acknowledged_at`, NULL AS `local_stock_entry`, 0 AS `retry_count`, NULL AS `branch_error`"
	)
	stock_rows = frappe.db.sql(
		f"""
		SELECT
			`name`, `branch_id`, `item_code`, `warehouse`, `company`, `qty_change`,
			`reference_doctype`, `reference_name`, {status_expr} AS `sync_status`,
			`is_synced`, `creation` {extra_cols}
		FROM `tabCloud Stock Sync Log`
		WHERE {tbl_where}
		ORDER BY `creation` DESC, `name` DESC
		LIMIT %s OFFSET %s
		""",
		tuple([*tbl_params, page_size, offset]),
		as_dict=True,
	)
	safe_stock_logs = []
	for r in stock_rows:
		safe_stock_logs.append(
			{
				"name": r["name"],
				"branch_id": r["branch_id"],
				"item_code": r["item_code"],
				"warehouse": r["warehouse"],
				"company": r.get("company"),
				"qty_change": float(r.get("qty_change") or 0),
				"reference_doctype": r.get("reference_doctype"),
				"reference_name": r.get("reference_name"),
				"sync_status": r["sync_status"],
				"is_synced": cint(r.get("is_synced")),
				"local_stock_entry": r.get("local_stock_entry"),
				"retry_count": int(r.get("retry_count") or 0),
				"branch_error": redact_sensitive_text(r.get("branch_error"), max_len=240) if r.get("branch_error") else None,
				"last_fetched_at": _iso_dt(r.get("last_fetched_at")),
				"acknowledged_at": _iso_dt(r.get("acknowledged_at")),
				"creation": _iso_dt(r.get("creation")),
			}
		)

	# 3. Recently modified Master DocTypes (Warehouse, Account, Item, Customer, POS Profile, etc.)
	target_dts = [doctype_filter] if (doctype_filter and doctype_filter in MASTER_SYNC_DOCTYPES) else list(KEY_INVENTORY_DOCTYPES)
	master_by_doctype: list[dict[str, Any]] = []
	recent_master_records: list[dict[str, Any]] = []
	win_start = start_dt or (ref_now - timedelta(days=30))

	for dt in target_dts:
		if not frappe.db.exists("DocType", dt):
			continue
		try:
			if frappe.get_meta(dt).issingle:
				cnt_total, cnt_win, latest = _single_doctype_stats(dt, win_start, end_dt)
				master_by_doctype.append(
					{
						"doctype": dt,
						"total": cnt_total,
						"modified_in_range": cnt_win,
						"last_modified_at": _iso_dt(latest),
					}
				)
				continue

			tbl = f"`tab{dt}`"
			cnt_total = int(frappe.db.sql(f"SELECT COUNT(*) FROM {tbl}")[0][0])
			cnt_win = int(
				frappe.db.sql(
					f"SELECT COUNT(*) FROM {tbl} WHERE `modified` >= %s AND `modified` <= %s",
					(win_start, end_dt),
				)[0][0]
			)
			latest = frappe.db.sql(f"SELECT MAX(`modified`) FROM {tbl}")[0][0]
			master_by_doctype.append(
				{
					"doctype": dt,
					"total": cnt_total,
					"modified_in_range": cnt_win,
					"last_modified_at": _iso_dt(latest),
				}
			)
			rec_where = "`modified` >= %s AND `modified` <= %s"
			rec_params: list[Any] = [win_start, end_dt]
			if search_filter:
				rec_where += " AND `name` LIKE %s"
				rec_params.append(f"%{search_filter}%")
			for r in frappe.db.sql(
				f"SELECT `name`, `modified`, `creation` FROM {tbl} WHERE {rec_where} ORDER BY `modified` DESC LIMIT 10",
				tuple(rec_params),
				as_dict=True,
			):
				recent_master_records.append(
					{
						"doctype": dt,
						"name": r["name"],
						"modified": _iso_dt(r.get("modified")),
						"creation": _iso_dt(r.get("creation")),
					}
				)
		except Exception:
			continue

	recent_master_records.sort(key=lambda x: str(x.get("modified") or ""), reverse=True)
	recent_master_records = recent_master_records[:40]
	authoritative_permissions = get_authoritative_permissions_summary()

	# 4. Rename Logs, Customer Merges & Expansion Errors
	rename_logs = [
		{
			"name": r["name"],
			"reference_doctype": r.get("reference_doctype"),
			"old_name": r.get("old_name"),
			"new_name": r.get("new_name"),
			"creation": _iso_dt(r.get("creation")),
		}
		for r in frappe.db.sql(
			"SELECT `name`, `reference_doctype`, `old_name`, `new_name`, `creation` FROM `tabCloud Rename Log` ORDER BY `creation` DESC LIMIT 25",
			as_dict=True,
		)
	]
	error_logs = [
		{
			"name": r["name"],
			"method": r.get("method"),
			"error": redact_sensitive_text(r.get("error"), max_len=400),
			"creation": _iso_dt(r.get("creation")),
		}
		for r in frappe.db.sql(
			"SELECT `name`, `method`, `error`, `creation` FROM `tabError Log` "
			"WHERE `method` LIKE '%%Master Sync Expansion Error%%' ORDER BY `creation` DESC LIMIT 20",
			as_dict=True,
		)
	]

	# Health classification
	reasons: list[str] = []
	if not infra.get("db_ok"):
		reasons.append("MariaDB connectivity failed.")
	if stock_summary["failed"] > 0:
		reasons.append(f"{stock_summary['failed']} stock delta(s) failed on branch.")
	if stale_branches > 0:
		reasons.append(f"{stale_branches} active branch(es) have not polled master data within 5 minutes.")
	if error_logs:
		reasons.append(f"{len(error_logs)} Master Sync Expansion Error(s) logged.")

	if not infra.get("db_ok"):
		overall_status = "CRITICAL"
	elif stock_summary["failed"] > 0 or stale_branches > 0 or error_logs:
		overall_status = "DEGRADED"
	else:
		overall_status = "HEALTHY"
		reasons = ["Master-data distribution and Cloud Stock Sync healthy."]

	return {
		"role": "CLOUD",
		"time_range": range_label,
		"checked_at": _iso_dt(ref_now),
		"overall_health": {"status": overall_status, "reasons": reasons},
		"infrastructure": {**infra, "scheduler_enabled": scheduler_enabled},
		"branch_polls": branch_polls,
		"stock_summary": stock_summary,
		"stock_logs": {
			"total": total_stock_rows,
			"page": page,
			"page_size": page_size,
			"total_pages": max(1, math.ceil(total_stock_rows / page_size)) if total_stock_rows else 1,
			"items": safe_stock_logs,
		},
		"authoritative_permissions": authoritative_permissions,
		"master_by_doctype": master_by_doctype,
		"recent_master_records": recent_master_records,
		"rename_logs": rename_logs,
		"error_logs": error_logs,
		"filter_options": {
			"branches": all_branch_ids,
			"stock_statuses": ["PENDING", "FETCHED", "ACKNOWLEDGED", "FAILED"],
			"doctypes": list(MASTER_SYNC_DOCTYPES),
		},
	}


@frappe.whitelist()
def get_branch_master_dashboard_data(filters: str | dict[str, Any] | None = None) -> dict[str, Any]:
	"""Return Local Branch Cloud-to-Local Master Data & Stock Sync monitoring telemetry."""
	if not (
		frappe.has_permission("Local Stock Sync Log", "read")
		or frappe.has_permission("Branch Sync Config", "read")
	):
		raise frappe.PermissionError("Not permitted to view Branch Master Sync Monitor.")

	f = _parse_filters(filters)
	ref_now = now_datetime()
	if not isinstance(ref_now, datetime):
		ref_now = datetime.fromisoformat(str(ref_now).replace(" ", "T"))

	start_dt, end_dt, _bucket_min, range_label = _parse_time_range(f, ref_now)
	page, page_size = _clean_page_params(f)

	doctype_filter = str(f.get("doctype") or f.get("reference_doctype") or "").strip()
	apply_status_filter = str(f.get("apply_status") or "").strip().upper()
	stock_status_filter = str(f.get("stock_status") or "").strip().upper()
	search_filter = str(f.get("search") or "").strip()

	cfg_rows = frappe.db.sql(
		"SELECT field, value FROM `tabSingles` WHERE doctype = 'Branch Sync Config' "
		"AND field IN ('branch_id', 'cloud_url', 'is_cloud', 'last_master_data_sync')"
	)
	cfg = {k: v for k, v in cfg_rows} if cfg_rows else {}
	branch_id = str(cfg.get("branch_id") or "").strip()
	cloud_url = str(cfg.get("cloud_url") or "").strip() or None
	last_sync_dt = _coerce_dt(cfg.get("last_master_data_sync"))
	last_sync_age = _age_seconds(last_sync_dt, ref_now) if last_sync_dt else None

	infra = check_redis_and_db_health()
	scheduler_enabled = _scheduler_active()

	workers_info = inspect_worker_health("BRANCH", now_dt=ref_now)
	master_poller = next(
		(w for w in (workers_info.get("workers") or []) if w.get("worker_type") == "MASTER_POLLER"),
		None,
	)

	poll_history: list[dict[str, Any]] = []
	if _table_exists("jk_sync_master_poll_log"):
		for pr in frappe.db.sql(
			"SELECT * FROM `jk_sync_master_poll_log` ORDER BY `polled_at` DESC LIMIT 20",
			as_dict=True,
		):
			poll_history.append(
				{
					"id": pr["id"],
					"polled_at": _iso_dt(pr.get("polled_at")),
					"cursor_before": pr.get("cursor_before"),
					"cursor_after": pr.get("cursor_after"),
					"master_count": int(pr.get("master_count") or 0),
					"stock_count": int(pr.get("stock_count") or 0),
					"rename_count": int(pr.get("rename_count") or 0),
					"error_count": int(pr.get("error_count") or 0),
					"duration_ms": int(pr.get("duration_ms") or 0),
					"status": pr.get("status"),
					"error_message": redact_sensitive_text(pr.get("error_message"), max_len=240)
					if pr.get("error_message")
					else None,
				}
			)

	# Local Stock Sync Log summary + paginated table
	has_err_cols = frappe.db.has_column("Local Stock Sync Log", "error_message")
	live_stock_counts = {
		str(r["status"]): int(r["cnt"] or 0)
		for r in frappe.db.sql(
			"SELECT `status`, COUNT(*) AS `cnt` FROM `tabLocal Stock Sync Log` GROUP BY `status`",
			as_dict=True,
		)
	}
	stock_summary = {
		"processing": live_stock_counts.get("PROCESSING", 0),
		"processed": live_stock_counts.get("PROCESSED", 0),
		"failed": live_stock_counts.get("FAILED", 0),
		"total": sum(live_stock_counts.values()),
	}

	st_where = ["1=1"]
	st_params: list[Any] = []
	if stock_status_filter:
		st_where.append("`status` = %s")
		st_params.append(stock_status_filter)
	if search_filter:
		like = f"%{search_filter}%"
		st_where.append("(`stock_delta_id` LIKE %s OR `item_code` LIKE %s OR `warehouse` LIKE %s)")
		st_params.extend([like, like, like])
	st_where_sql = " AND ".join(st_where)
	total_stock = int(
		frappe.db.sql(f"SELECT COUNT(*) FROM `tabLocal Stock Sync Log` WHERE {st_where_sql}", tuple(st_params))[0][0]
	)
	offset = (page - 1) * page_size
	extra_st_cols = (
		", `reference_doctype`, `reference_name`, `stock_entry`, `retry_count`, `last_attempt_at`, `error_message`"
		if has_err_cols
		else ", NULL AS `reference_doctype`, NULL AS `reference_name`, NULL AS `stock_entry`, 0 AS `retry_count`, NULL AS `last_attempt_at`, NULL AS `error_message`"
	)
	stock_items = [
		{
			"name": r["name"],
			"stock_delta_id": r["stock_delta_id"],
			"status": r["status"],
			"item_code": r["item_code"],
			"warehouse": r["warehouse"],
			"qty_change": float(r.get("qty_change") or 0),
			"reference_doctype": r.get("reference_doctype"),
			"reference_name": r.get("reference_name"),
			"stock_entry": r.get("stock_entry"),
			"retry_count": int(r.get("retry_count") or 0),
			"last_attempt_at": _iso_dt(r.get("last_attempt_at")),
			"error_message": redact_sensitive_text(r.get("error_message"), max_len=260) if r.get("error_message") else None,
			"modified": _iso_dt(r.get("modified")),
		}
		for r in frappe.db.sql(
			f"""
			SELECT `name`, `stock_delta_id`, `status`, `item_code`, `warehouse`, `qty_change`, `modified` {extra_st_cols}
			FROM `tabLocal Stock Sync Log`
			WHERE {st_where_sql}
			ORDER BY `modified` DESC, `name` DESC
			LIMIT %s OFFSET %s
			""",
			tuple([*st_params, page_size, offset]),
			as_dict=True,
		)
	]

	# Master Apply Audit Log (jk_sync_master_apply_log)
	apply_summary: dict[str, Any] = {"total": 0, "success": 0, "failed": 0, "by_doctype": []}
	apply_logs_page: dict[str, Any] = {"total": 0, "page": page, "page_size": page_size, "total_pages": 1, "items": []}
	if _table_exists("jk_sync_master_apply_log"):
		aw_parts = ["1=1"]
		aw_params: list[Any] = []
		if start_dt is not None:
			aw_parts.append("`synced_at` >= %s")
			aw_params.append(start_dt)
		aw_parts.append("`synced_at` <= %s")
		aw_params.append(end_dt)
		if doctype_filter:
			aw_parts.append("`reference_doctype` = %s")
			aw_params.append(doctype_filter)
		aw_base = " AND ".join(aw_parts)

		by_dt = frappe.db.sql(
			f"""
			SELECT
				`reference_doctype`,
				COUNT(*) AS `total`,
				SUM(CASE WHEN `status` = 'SUCCESS' THEN 1 ELSE 0 END) AS `success`,
				SUM(CASE WHEN `status` = 'FAILED' THEN 1 ELSE 0 END) AS `failed`
			FROM `jk_sync_master_apply_log`
			WHERE {aw_base}
			GROUP BY `reference_doctype`
			ORDER BY `total` DESC
			""",
			tuple(aw_params),
			as_dict=True,
		)
		apply_summary = {
			"total": sum(int(x["total"] or 0) for x in by_dt),
			"success": sum(int(x["success"] or 0) for x in by_dt),
			"failed": sum(int(x["failed"] or 0) for x in by_dt),
			"by_doctype": by_dt,
		}

		ap_parts = list(aw_parts)
		ap_params = list(aw_params)
		if apply_status_filter:
			ap_parts.append("`status` = %s")
			ap_params.append(apply_status_filter)
		if search_filter:
			like = f"%{search_filter}%"
			ap_parts.append("(`reference_name` LIKE %s OR `reference_doctype` LIKE %s OR `error_message` LIKE %s)")
			ap_params.extend([like, like, like])
		ap_where = " AND ".join(ap_parts)
		ap_total = int(
			frappe.db.sql(f"SELECT COUNT(*) FROM `jk_sync_master_apply_log` WHERE {ap_where}", tuple(ap_params))[0][0]
		)
		ap_items = [
			{
				"id": r["id"],
				"batch_id": r["batch_id"],
				"reference_doctype": r["reference_doctype"],
				"reference_name": r["reference_name"],
				"action": r["action"],
				"status": r["status"],
				"error_message": redact_sensitive_text(r.get("error_message"), max_len=300) if r.get("error_message") else None,
				"synced_at": _iso_dt(r.get("synced_at")),
			}
			for r in frappe.db.sql(
				f"""
				SELECT `id`, `batch_id`, `reference_doctype`, `reference_name`, `action`, `status`, `error_message`, `synced_at`
				FROM `jk_sync_master_apply_log`
				WHERE {ap_where}
				ORDER BY `synced_at` DESC, `id` DESC
				LIMIT %s OFFSET %s
				""",
				tuple([*ap_params, page_size, offset]),
				as_dict=True,
			)
		]
		apply_logs_page = {
			"total": ap_total,
			"page": page,
			"page_size": page_size,
			"total_pages": max(1, math.ceil(ap_total / page_size)) if ap_total else 1,
			"items": ap_items,
		}

	# Local Master Inventory Snapshot (key DocTypes)
	local_inventory: list[dict[str, Any]] = []
	for dt in KEY_INVENTORY_DOCTYPES:
		if not frappe.db.exists("DocType", dt):
			continue
		try:
			if frappe.get_meta(dt).issingle:
				cnt, _cnt_win, latest = _single_doctype_stats(dt)
				local_inventory.append({"doctype": dt, "count": cnt, "last_modified_at": _iso_dt(latest)})
				continue
			tbl = f"`tab{dt}`"
			cnt = int(frappe.db.sql(f"SELECT COUNT(*) FROM {tbl}")[0][0])
			latest = frappe.db.sql(f"SELECT MAX(`modified`) FROM {tbl}")[0][0]
			local_inventory.append({"doctype": dt, "count": cnt, "last_modified_at": _iso_dt(latest)})
		except Exception:
			continue

	authoritative_permissions = get_authoritative_permissions_summary()
	bootstrap_status = get_bootstrap_progress_summary()

	rename_logs = [
		{
			"name": r["name"],
			"reference_doctype": r.get("reference_doctype"),
			"old_name": r.get("old_name"),
			"new_name": r.get("new_name"),
			"status": r.get("status"),
			"error_log": redact_sensitive_text(r.get("error_log"), max_len=240) if r.get("error_log") else None,
			"creation": _iso_dt(r.get("creation")),
		}
		for r in frappe.db.sql(
			"SELECT `name`, `reference_doctype`, `old_name`, `new_name`, `status`, `error_log`, `creation` "
			"FROM `tabCloud Rename Log` ORDER BY `creation` DESC LIMIT 20",
			as_dict=True,
		)
	]
	error_logs = [
		{
			"name": r["name"],
			"method": r.get("method"),
			"error": redact_sensitive_text(r.get("error"), max_len=400),
			"creation": _iso_dt(r.get("creation")),
		}
		for r in frappe.db.sql(
			"SELECT `name`, `method`, `error`, `creation` FROM `tabError Log` "
			"WHERE `method` IN ('Master Data Sync Error', 'Tree Rebuild Error', 'Sync Polling Error', 'Opening Stock Sync Error') "
			"   OR `method` LIKE 'Failed to inject stock delta%%' OR `method` LIKE 'Rename Failed%%' "
			"ORDER BY `creation` DESC LIMIT 25",
			as_dict=True,
		)
	]

	reasons: list[str] = []
	latest_poll = poll_history[0] if poll_history else None
	if not infra.get("db_ok"):
		reasons.append("MariaDB connectivity failed.")
	if stock_summary["failed"] > 0:
		reasons.append(f"{stock_summary['failed']} Local Stock Sync Log delta(s) FAILED.")
	if apply_summary["failed"] > 0:
		reasons.append(f"{apply_summary['failed']} master record upsert(s)/rename(s) failed in window.")
	if latest_poll and latest_poll.get("status") == "FAILED":
		reasons.append(f"Last master poll failed: {latest_poll.get('error_message') or 'See error log'}")
	if master_poller and master_poller.get("online_status") == "OFFLINE":
		reasons.append("Master Poller heartbeat is OFFLINE.")

	if not infra.get("db_ok") or (latest_poll and latest_poll.get("status") == "FAILED"):
		overall_status = "CRITICAL"
	elif stock_summary["failed"] > 0 or apply_summary["failed"] > 0 or (master_poller and master_poller.get("online_status") == "OFFLINE"):
		overall_status = "DEGRADED"
	elif not last_sync_dt and not latest_poll:
		overall_status = "UNKNOWN"
		reasons = ["Master Data Poller has not completed a poll on this node yet."]
	else:
		overall_status = "HEALTHY"
		reasons = ["Master Data & Stock Delta synchronization healthy."]

	return {
		"role": "BRANCH",
		"branch_id": branch_id,
		"cloud_url": cloud_url,
		"time_range": range_label,
		"checked_at": _iso_dt(ref_now),
		"last_master_data_sync": _iso_dt(last_sync_dt),
		"last_sync_age_seconds": last_sync_age,
		"overall_health": {"status": overall_status, "reasons": reasons},
		"infrastructure": {**infra, "scheduler_enabled": scheduler_enabled},
		"master_poller": {
			"status": (master_poller or {}).get("health_status") or "UNKNOWN",
			"online_status": (master_poller or {}).get("online_status") or "OFFLINE",
			"last_heartbeat_at": (master_poller or {}).get("last_heartbeat_at"),
			"uptime_seconds": (master_poller or {}).get("uptime_seconds"),
			"last_error": (master_poller or {}).get("last_error"),
			"recent_polls": poll_history,
		},
		"stock_summary": stock_summary,
		"stock_logs": {
			"total": total_stock,
			"page": page,
			"page_size": page_size,
			"total_pages": max(1, math.ceil(total_stock / page_size)) if total_stock else 1,
			"items": stock_items,
		},
		"apply_summary": apply_summary,
		"apply_logs": apply_logs_page,
		"authoritative_permissions": authoritative_permissions,
		"bootstrap_status": bootstrap_status,
		"local_inventory": local_inventory,
		"rename_logs": rename_logs,
		"error_logs": error_logs,
		"filter_options": {
			"doctypes": list(MASTER_SYNC_DOCTYPES),
			"apply_statuses": ["SUCCESS", "FAILED"],
			"stock_statuses": ["PROCESSING", "PROCESSED", "FAILED"],
		},
	}
