"""Dashboard aggregation, health classification, filtering, and drill-down APIs (Cloud & Local Branch)."""

from __future__ import annotations

import json
import math
from datetime import datetime, timedelta
from typing import Any

import frappe
from frappe.utils import cint, now_datetime

from jk_sync.sync.deployment import check_supervisor_drift
from jk_sync.sync.heartbeat import (
	METRICS_BUCKET_TABLE,
	check_redis_and_db_health,
	inspect_worker_health,
)
from jk_sync.sync.monitoring import (
	MARKER_CLOUD_LAST_COMM,
	MARKER_OUTBOX_LAST_SUCCESS,
	MARKER_STATUS_POLL_GAP,
	MARKER_STATUS_POLL_LAST,
	MARKER_STATUS_POLL_STATE,
	OPERATOR_GUIDANCE,
	_age_seconds,
	_iso_dt,
	_read_rq_queue_depths,
	check_sync_readiness,
)
from jk_sync.sync.runtime_locks import get_runtime_marker, redact_sensitive_text

DEFAULT_PAGE_SIZE = 25
MAX_PAGE_SIZE = 100


def _parse_filters(raw_filters: str | dict[str, Any] | None) -> dict[str, Any]:
	if not raw_filters:
		return {}
	if isinstance(raw_filters, str):
		try:
			parsed = json.loads(raw_filters)
			return parsed if isinstance(parsed, dict) else {}
		except Exception:
			return {}
	return dict(raw_filters) if isinstance(raw_filters, dict) else {}


def _coerce_dt(val: Any) -> datetime | None:
	if val is None or val == "":
		return None
	if isinstance(val, datetime):
		return val.replace(tzinfo=None)
	text = str(val).strip()
	if not text:
		return None
	try:
		return datetime.fromisoformat(text.replace("Z", "").replace(" ", "T")).replace(tzinfo=None)
	except Exception:
		return None


def _parse_time_range(filters: dict[str, Any], ref_now: datetime) -> tuple[datetime | None, datetime, int, str]:
	"""Return (start_dt, end_dt, bucket_minutes, normalized_label)."""
	tr = str(filters.get("time_range") or "24h").strip().lower()
	from_dt = _coerce_dt(filters.get("from_dt"))
	to_dt = _coerce_dt(filters.get("to_dt")) or ref_now

	if tr == "custom" and from_dt is not None:
		span_min = max(1, int((to_dt - from_dt).total_seconds() // 60))
		bucket_min = 1 if span_min <= 120 else (15 if span_min <= 1440 else 60)
		return from_dt, to_dt, bucket_min, "custom"
	if tr == "15m":
		return ref_now - timedelta(minutes=15), ref_now, 1, "15m"
	if tr == "1h":
		return ref_now - timedelta(hours=1), ref_now, 1, "1h"
	if tr == "7d":
		return ref_now - timedelta(days=7), ref_now, 360, "7d"
	if tr == "all":
		return None, ref_now, 1440, "all"
	return ref_now - timedelta(hours=24), ref_now, 60, "24h"


def _clean_page_params(filters: dict[str, Any]) -> tuple[int, int]:
	page = max(1, cint(filters.get("page") or 1))
	page_size = min(MAX_PAGE_SIZE, max(5, cint(filters.get("page_size") or DEFAULT_PAGE_SIZE)))
	return page, page_size


def _compute_duration_stats(durations_ms: list[float]) -> dict[str, Any]:
	if not durations_ms:
		return {"avg": None, "median": None, "max": None, "sample_count": 0}
	sorted_vals = sorted(float(v) for v in durations_ms if v is not None and v >= 0)
	if not sorted_vals:
		return {"avg": None, "median": None, "max": None, "sample_count": 0}
	n = len(sorted_vals)
	mid = n // 2
	median = sorted_vals[mid] if n % 2 == 1 else (sorted_vals[mid - 1] + sorted_vals[mid]) / 2.0
	return {
		"avg": round(sum(sorted_vals) / n, 1),
		"median": round(median, 1),
		"max": round(sorted_vals[-1], 1),
		"sample_count": n,
	}


def compute_overall_health(
	*,
	role: str,
	sync_v2_enabled: bool,
	infra: dict[str, Any],
	worker_summary: dict[str, Any],
	expired_leases: int = 0,
	dead_letter_count: int = 0,
	permanent_failed_count: int = 0,
	retry_count: int = 0,
	blocked_count: int = 0,
	backlog_age_seconds: int | None = None,
	status_poll_error: bool = False,
	queue_stall_flags: dict[str, bool] | None = None,
) -> dict[str, Any]:
	"""Compute canonical operational health level: HEALTHY, DEGRADED, CRITICAL, OFFLINE, or UNKNOWN."""
	reasons: list[str] = []
	infra_down = (not infra.get("db_ok", True)) or (not infra.get("redis_ok", True))
	if not infra.get("db_ok", True):
		reasons.append("MariaDB connectivity failed.")
	if not infra.get("redis_ok", True):
		reasons.append("Redis connectivity failed.")

	total_workers = int(worker_summary.get("total") or 0)
	online_workers = int(worker_summary.get("online") or 0)
	offline_workers = int(worker_summary.get("offline") or 0)
	stale_workers = int(worker_summary.get("stale") or 0)
	unhealthy_workers = int(worker_summary.get("unhealthy") or 0)
	stuck_workers = int(worker_summary.get("stuck") or 0)
	failing_workers = int(worker_summary.get("repeatedly_failing") or 0)
	unable_workers = int(worker_summary.get("unable_to_consume") or 0)

	if stuck_workers:
		reasons.append(f"{stuck_workers} worker(s) stuck on long-running job.")
	if unable_workers or any((queue_stall_flags or {}).values()):
		reasons.append("Worker(s) alive but unable to consume pending queue backlog.")
	if failing_workers:
		reasons.append(f"{failing_workers} worker(s) failing repeatedly.")
	if expired_leases > 0:
		reasons.append(f"{expired_leases} expired processing/group lease(s) detected.")
	if dead_letter_count > 0:
		reasons.append(f"{dead_letter_count} dead-letter event(s) require attention.")
	if permanent_failed_count > 0:
		reasons.append(f"{permanent_failed_count} permanent failure(s) present.")
	if offline_workers > 0 and online_workers > 0:
		reasons.append(f"{offline_workers} of {total_workers} worker(s) offline.")
	if stale_workers > 0:
		reasons.append(f"{stale_workers} worker(s) reporting stale heartbeats.")
	if status_poll_error:
		reasons.append("Status feedback poller reported an error or stall.")
	if retry_count > 0:
		reasons.append(f"{retry_count} event(s) waiting for retry.")
	if blocked_count > 0:
		reasons.append(f"{blocked_count} event(s) blocked by dependencies.")
	if backlog_age_seconds is not None and backlog_age_seconds > 900:
		reasons.append(f"Oldest pending backlog age is {backlog_age_seconds}s.")

	# Status classification priority
	if total_workers > 0 and online_workers == 0:
		if "All registered workers are offline." not in reasons:
			reasons.insert(0, "All registered workers are offline.")
		return {"status": "OFFLINE", "reasons": reasons}

	if infra_down or stuck_workers > 0 or unable_workers > 0 or failing_workers > 0:
		return {"status": "CRITICAL", "reasons": reasons}

	if not sync_v2_enabled and total_workers == 0:
		return {"status": "UNKNOWN", "reasons": ["Sync V2 is disabled and no live workers registered."]}

	if sync_v2_enabled and online_workers == 0:
		if role.upper() == "CLOUD":
			reasons.insert(0, "No online Cloud synchronization workers detected.")
			return {"status": "OFFLINE", "reasons": reasons}
		if total_workers > 0:
			reasons.insert(0, "Local synchronization workers are offline.")
			return {"status": "OFFLINE", "reasons": reasons}

	if dead_letter_count > 0 or permanent_failed_count > 0 or expired_leases > 0:
		return {"status": "CRITICAL", "reasons": reasons}

	if (
		offline_workers > 0
		or stale_workers > 0
		or unhealthy_workers > 0
		or status_poll_error
		or retry_count > 0
		or blocked_count > 0
		or (backlog_age_seconds is not None and backlog_age_seconds > 300)
	):
		return {"status": "DEGRADED", "reasons": reasons}

	return {"status": "HEALTHY", "reasons": ["All workers online and synchronization pipelines healthy."]}


def _detect_cloud_queue_stalls(
	rq_queues: dict[str, Any],
	ref_now: datetime,
	timeout_seconds: int,
	role_workers_raw: list[dict[str, Any]] | None = None,
) -> dict[str, bool]:
	"""Detect queues with pending work aged past timeout_seconds where workers aren't actively progressing."""
	stalls = {"jk_sync_stage2": False, "jk_sync_stage3": False}
	cutoff = ref_now - timedelta(seconds=max(30, int(timeout_seconds)))

	try:
		s2_old = frappe.db.sql(
			"SELECT MIN(`creation`) FROM `tabBranch Sync Inbox` WHERE `status` IN ('RECEIVED', 'STAGE2_RETRY_WAIT') "
			"AND (`next_retry_at` IS NULL OR `next_retry_at` <= %s)",
			(ref_now,),
		)[0][0]
		s2_active = int(
			frappe.db.sql("SELECT COUNT(*) FROM `tabBranch Sync Inbox` WHERE `status` = 'STAGE2_PROCESSING'")[0][0]
		)
		s2_depth = int((rq_queues or {}).get("jk_sync_stage2") or 0)
		if ((s2_old is not None and s2_old <= cutoff) or s2_depth > 0) and s2_active == 0:
			# Verify if any stage2 worker completed something recently
			recent_s2 = False
			for w in role_workers_raw or []:
				if "jk_sync_stage2" in str(w.get("queue_name") or ""):
					if w.get("activity_status") == "BUSY":
						recent_s2 = True
					lca = _coerce_dt(w.get("last_completed_at"))
					if lca and lca >= cutoff:
						recent_s2 = True
			if (s2_old is not None and s2_old <= cutoff) and not recent_s2:
				stalls["jk_sync_stage2"] = True
	except Exception:
		pass

	try:
		s3_old = frappe.db.sql(
			"SELECT MIN(`creation`) FROM `tabBranch Sync Inbox` WHERE `status` IN ('STAGE2_DONE', 'STAGE3_RETRY_WAIT') "
			"AND (`next_retry_at` IS NULL OR `next_retry_at` <= %s)",
			(ref_now,),
		)[0][0]
		s3_active = int(
			frappe.db.sql("SELECT COUNT(*) FROM `tabBranch Sync Inbox` WHERE `status` = 'STAGE3_PROCESSING'")[0][0]
		)
		s3_depth = int((rq_queues or {}).get("jk_sync_stage3") or 0)
		if ((s3_old is not None and s3_old <= cutoff) or s3_depth > 0) and s3_active == 0:
			recent_s3 = False
			for w in role_workers_raw or []:
				if "jk_sync_stage3" in str(w.get("queue_name") or ""):
					if w.get("activity_status") == "BUSY":
						recent_s3 = True
					lca = _coerce_dt(w.get("last_completed_at"))
					if lca and lca >= cutoff:
						recent_s3 = True
			if (s3_old is not None and s3_old <= cutoff) and not recent_s3:
				stalls["jk_sync_stage3"] = True
	except Exception:
		pass

	return stalls


def _load_metrics_series(
	*,
	role: str,
	start_dt: datetime | None,
	end_dt: datetime,
	bucket_minutes: int,
	branch_id: str | None = None,
	event_type: str | None = None,
) -> dict[str, Any]:
	"""Aggregate jk_sync_metrics_bucket into evenly ordered time-series arrays for charts."""
	try:
		if not frappe.db.sql(
			"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'jk_sync_metrics_bucket'"
		):
			return {"labels": [], "points": []}
	except Exception:
		return {"labels": [], "points": []}

	where_parts = ["`role` = %s", "`bucket_start` <= %s"]
	params: list[Any] = [role.upper(), end_dt]
	if start_dt is not None:
		where_parts.append("`bucket_start` >= %s")
		params.append(start_dt)
	if branch_id:
		where_parts.append("`branch_id` IN (%s, 'ALL')")
		params.append(branch_id)
	if event_type:
		where_parts.append("`event_type` IN (%s, 'ALL')")
		params.append(event_type)

	rows = frappe.db.sql(
		f"""
		SELECT
			`bucket_start`,
			`event_type`,
			`accepted_count`,
			`rejected_count`,
			`processed_count`,
			`failed_count`,
			`retried_count`,
			`dead_letter_count`,
			`blocked_count`,
			`outbox_pending_gauge`,
			`stage2_pending_gauge`,
			`stage3_pending_gauge`,
			`workers_online_gauge`,
			`duration_sum_ms`,
			`duration_count`,
			`duration_max_ms`
		FROM {METRICS_BUCKET_TABLE}
		WHERE {" AND ".join(where_parts)}
		ORDER BY `bucket_start` ASC
		""",
		tuple(params),
		as_dict=True,
	)

	grouped: dict[datetime, dict[str, Any]] = {}
	b_sec = max(60, int(bucket_minutes) * 60)
	for r in rows:
		dt = _coerce_dt(r.get("bucket_start"))
		if dt is None:
			continue
		epoch = int(dt.timestamp())
		floored = datetime.fromtimestamp(epoch - (epoch % b_sec))
		slot = grouped.setdefault(
			floored,
			{
				"bucket_start": floored.strftime("%Y-%m-%d %H:%M"),
				"accepted": 0,
				"rejected": 0,
				"processed": 0,
				"failed": 0,
				"retried": 0,
				"dead_letter": 0,
				"blocked": 0,
				"outbox_backlog": 0,
				"stage2_backlog": 0,
				"stage3_backlog": 0,
				"workers_online": 0,
				"dur_sum_ms": 0,
				"dur_cnt": 0,
				"dur_max_ms": 0,
			},
		)
		slot["accepted"] += int(r.get("accepted_count") or 0)
		slot["rejected"] += int(r.get("rejected_count") or 0)
		slot["processed"] += int(r.get("processed_count") or 0)
		slot["failed"] += int(r.get("failed_count") or 0)
		slot["retried"] += int(r.get("retried_count") or 0)
		slot["dead_letter"] += int(r.get("dead_letter_count") or 0)
		slot["blocked"] += int(r.get("blocked_count") or 0)
		if r.get("event_type") == "ALL":
			slot["outbox_backlog"] = max(slot["outbox_backlog"], int(r.get("outbox_pending_gauge") or 0))
			slot["stage2_backlog"] = max(slot["stage2_backlog"], int(r.get("stage2_pending_gauge") or 0))
			slot["stage3_backlog"] = max(slot["stage3_backlog"], int(r.get("stage3_pending_gauge") or 0))
			slot["workers_online"] = max(slot["workers_online"], int(r.get("workers_online_gauge") or 0))
		slot["dur_sum_ms"] += int(r.get("duration_sum_ms") or 0)
		slot["dur_cnt"] += int(r.get("duration_count") or 0)
		slot["dur_max_ms"] = max(slot["dur_max_ms"], int(r.get("duration_max_ms") or 0))

	ordered_keys = sorted(grouped.keys())
	labels: list[str] = []
	points: list[dict[str, Any]] = []
	for k in ordered_keys:
		item = grouped[k]
		avg_ms = round(item["dur_sum_ms"] / item["dur_cnt"], 1) if item["dur_cnt"] > 0 else 0.0
		item["avg_duration_ms"] = avg_ms
		labels.append(item["bucket_start"][11:] if bucket_minutes < 1440 else item["bucket_start"][:10])
		points.append(item)

	return {"labels": labels, "points": points}


def _collect_cloud_alerts(
	overall: dict[str, Any],
	workers_info: dict[str, Any],
	processing: dict[str, Any],
	infra: dict[str, Any],
) -> list[dict[str, str]]:
	alerts: list[dict[str, str]] = []
	for rsn in overall.get("reasons") or []:
		if overall["status"] in ("CRITICAL", "OFFLINE"):
			alerts.append({"level": "danger", "title": overall["status"], "message": rsn})
		elif overall["status"] == "DEGRADED":
			alerts.append({"level": "warning", "title": "DEGRADED", "message": rsn})

	if not infra.get("redis_ok") or workers_info.get("summary", {}).get("unable_to_consume", 0) > 0:
		g = OPERATOR_GUIDANCE["QUEUE_OUTAGE"]
		alerts.append({"level": "warning", "title": g["symptom"], "message": g["action"]})
	if processing.get("expired_leases", 0) > 0:
		g = OPERATOR_GUIDANCE["STUCK_LEASE"]
		alerts.append({"level": "warning", "title": g["symptom"], "message": g["action"]})
	if processing.get("blocked_dependency", 0) > 0:
		g = OPERATOR_GUIDANCE["DEPENDENCY_FAILURE"]
		alerts.append({"level": "info", "title": g["symptom"], "message": g["action"]})
	if processing.get("dead_letter", 0) > 0:
		g = OPERATOR_GUIDANCE["DEAD_LETTER_EVENT"]
		alerts.append({"level": "danger", "title": g["symptom"], "message": g["action"]})
	return alerts


@frappe.whitelist()
def get_cloud_dashboard_data(filters: str | dict[str, Any] | None = None) -> dict[str, Any]:
	"""Return comprehensive Cloud Sync Operations Dashboard data (Workers, Stage 1/2/3, Branches, Charts, Inbox)."""
	if not (
		frappe.has_permission("Branch Sync Inbox", "read")
		or frappe.has_permission("Branch Sync Config", "read")
	):
		raise frappe.PermissionError("Not permitted to view Cloud Sync Dashboard.")

	f = _parse_filters(filters)
	ref_now = now_datetime()
	if not isinstance(ref_now, datetime):
		ref_now = datetime.fromisoformat(str(ref_now).replace(" ", "T"))

	start_dt, end_dt, bucket_min, range_label = _parse_time_range(f, ref_now)
	page, page_size = _clean_page_params(f)

	cfg_rows = frappe.db.sql(
		"SELECT field, value FROM `tabSingles` WHERE doctype = 'Branch Sync Config' "
		"AND field IN ('branch_id', 'is_cloud', 'sync_v2_enabled', 'heartbeat_timeout_seconds')"
	)
	cfg = {k: v for k, v in cfg_rows} if cfg_rows else {}
	is_cloud = cint(cfg.get("is_cloud", 0)) == 1
	sync_v2_enabled = cint(cfg.get("sync_v2_enabled", 0)) == 1
	hb_timeout = max(10, cint(cfg.get("heartbeat_timeout_seconds") or 45))

	rq_info = _read_rq_queue_depths()
	rq_queues = rq_info.get("queues") or {}

	# Inspect workers first cleanly, then check queue stalls against active workers
	pre_workers = inspect_worker_health("CLOUD", rq_queue_depths=rq_queues, now_dt=ref_now)
	stall_flags = _detect_cloud_queue_stalls(
		rq_queues,
		ref_now,
		hb_timeout,
		role_workers_raw=pre_workers.get("workers") or [],
	)
	if any(stall_flags.values()):
		workers_info = inspect_worker_health(
			"CLOUD",
			rq_queue_depths=rq_queues,
			queue_stall_flags=stall_flags,
			now_dt=ref_now,
		)
	else:
		workers_info = pre_workers

	# Optional worker / queue filter for worker table
	filter_worker = str(f.get("worker_id") or "").strip()
	filter_queue = str(f.get("queue_name") or "").strip()
	all_worker_items = workers_info.get("workers") or []
	filtered_workers = [
		w
		for w in all_worker_items
		if (not filter_worker or w.get("worker_id") == filter_worker or w.get("worker_name") == filter_worker)
		and (not filter_queue or filter_queue in str(w.get("queue_name") or ""))
	]

	# Build base WHERE clause for Inbox metrics & records
	where_parts = ["1=1"]
	params: list[Any] = []
	branch_filter = str(f.get("branch_id") or "").strip()
	event_type_filter = str(f.get("event_type") or "").strip()
	status_filter = str(f.get("status") or "").strip()
	err_cat_filter = str(f.get("error_category") or "").strip()
	search_filter = str(f.get("search") or "").strip()

	if branch_filter:
		where_parts.append("`branch_id` = %s")
		params.append(branch_filter)
	if event_type_filter:
		where_parts.append("`event_type` = %s")
		params.append(event_type_filter)
	if start_dt is not None:
		where_parts.append("`creation` >= %s")
		params.append(start_dt)
	where_parts.append("`creation` <= %s")
	params.append(end_dt)

	metric_where = " AND ".join(where_parts)
	metric_params = tuple(params)

	status_counts = {
		str(r["status"]): int(r["cnt"])
		for r in frappe.db.sql(
			f"SELECT `status`, COUNT(*) AS `cnt` FROM `tabBranch Sync Inbox` WHERE {metric_where} GROUP BY `status`",
			metric_params,
			as_dict=True,
		)
	}
	total_received = sum(status_counts.values())

	# Live un-time-bounded backlog counts for operational safety
	live_counts = {
		str(r["status"]): int(r["cnt"])
		for r in frappe.db.sql(
			"SELECT `status`, COUNT(*) AS `cnt` FROM `tabBranch Sync Inbox`"
			+ (" WHERE `branch_id` = %s" if branch_filter else "")
			+ " GROUP BY `status`",
			((branch_filter,) if branch_filter else ()),
			as_dict=True,
		)
	}

	expired_inbox_leases = int(
		frappe.db.sql(
			"SELECT COUNT(*) FROM `tabBranch Sync Inbox` USE INDEX (idx_inbox_lease_scan) "
			"WHERE `status` IN ('STAGE2_PROCESSING', 'STAGE3_PROCESSING') "
			"AND `lease_expires_at` IS NOT NULL AND `lease_expires_at` <= %s",
			(ref_now,),
		)[0][0]
	)
	stage3_locked = int(
		frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage3_group` WHERE `status` = 'LOCKED'")[0][0]
	)
	stage3_expired = int(
		frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_stage3_group` WHERE `status` = 'LOCKED' AND `lease_expires_at` <= %s",
			(ref_now,),
		)[0][0]
	)

	oldest_pending_row = frappe.db.sql(
		"SELECT `name`, `event_id`, `branch_id`, `status`, `creation` FROM `tabBranch Sync Inbox` "
		"WHERE `status` IN ('RECEIVED', 'STAGE2_RETRY_WAIT', 'STAGE2_DONE', 'STAGE3_RETRY_WAIT', 'STAGE2_PROCESSING', 'STAGE3_PROCESSING')"
		+ (" AND `branch_id` = %s" if branch_filter else "")
		+ " ORDER BY `creation` ASC LIMIT 1",
		((branch_filter,) if branch_filter else ()),
		as_dict=True,
	)
	oldest_pending = None
	backlog_age_s = None
	if oldest_pending_row:
		op = oldest_pending_row[0]
		backlog_age_s = _age_seconds(op.get("creation"), ref_now)
		oldest_pending = {
			"name": op["name"],
			"event_id": op["event_id"],
			"branch_id": op["branch_id"],
			"status": op["status"],
			"creation": _iso_dt(op["creation"]),
			"age_seconds": backlog_age_s,
		}

	# Processing durations (actual end-to-end creation -> processed_at in ms)
	dur_rows = frappe.db.sql(
		f"""
		SELECT TIMESTAMPDIFF(MICROSECOND, `creation`, `processed_at`) / 1000.0 AS `dur_ms`
		FROM `tabBranch Sync Inbox`
		WHERE {metric_where} AND `status` = 'PROCESSED' AND `processed_at` IS NOT NULL AND `processed_at` >= `creation`
		ORDER BY `processed_at` DESC
		LIMIT 2000
		""",
		metric_params,
	)
	duration_stats = _compute_duration_stats([float(r[0]) for r in dur_rows if r[0] is not None])

	# Stage 1 rejected count from jk_sync_metrics_bucket over the requested window
	s1_where = ["`role` = 'CLOUD'", "`event_type` != 'ALL'", "`bucket_start` <= %s"]
	s1_params: list[Any] = [end_dt]
	if start_dt is not None:
		s1_where.append("`bucket_start` >= %s")
		s1_params.append(start_dt)
	if branch_filter:
		s1_where.append("`branch_id` IN (%s, 'ALL')")
		s1_params.append(branch_filter)
	s1_rejected = 0
	s1_accepted = total_received
	try:
		if frappe.db.sql(
			"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'jk_sync_metrics_bucket'"
		):
			s1_row = frappe.db.sql(
				f"SELECT COALESCE(SUM(`accepted_count`), 0), COALESCE(SUM(`rejected_count`), 0) FROM {METRICS_BUCKET_TABLE} WHERE {' AND '.join(s1_where)}",
				tuple(s1_params),
			)[0]
			if int(s1_row[0] or 0) > s1_accepted:
				s1_accepted = int(s1_row[0] or 0)
			s1_rejected = int(s1_row[1] or 0)
	except Exception:
		pass

	processed_in_window = status_counts.get("PROCESSED", 0)
	elapsed_minutes = (
		max(1.0, (end_dt - start_dt).total_seconds() / 60.0)
		if start_dt is not None
		else max(1.0, (backlog_age_s or 60) / 60.0)
	)
	throughput_per_min = round(processed_in_window / elapsed_minutes, 2)

	stage2_completed_win = (
		status_counts.get("STAGE2_DONE", 0)
		+ status_counts.get("STAGE3_PROCESSING", 0)
		+ status_counts.get("STAGE3_RETRY_WAIT", 0)
		+ status_counts.get("PROCESSED", 0)
	)

	processing = {
		"total_received": total_received,
		"stage1": {"accepted": s1_accepted, "rejected": s1_rejected},
		"stage2": {
			"pending": live_counts.get("RECEIVED", 0),
			"processing": live_counts.get("STAGE2_PROCESSING", 0),
			"completed": stage2_completed_win,
			"retry": live_counts.get("STAGE2_RETRY_WAIT", 0),
		},
		"stage3": {
			"pending": live_counts.get("STAGE2_DONE", 0),
			"processing": live_counts.get("STAGE3_PROCESSING", 0),
			"completed": processed_in_window,
			"retry": live_counts.get("STAGE3_RETRY_WAIT", 0),
		},
		"blocked_dependency": live_counts.get("BLOCKED_BY_DEPENDENCY", 0),
		"dead_letter": live_counts.get("DEAD_LETTER", 0),
		"permanent_failure": live_counts.get("FAILED", 0),
		"processed": processed_in_window,
		"throughput_per_min": throughput_per_min,
		"oldest_pending": oldest_pending,
		"backlog_age_seconds": backlog_age_s,
		"duration_ms": duration_stats,
		"expired_leases": expired_inbox_leases + stage3_expired,
		"expired_inbox_leases": expired_inbox_leases,
		"stage3_groups_locked": stage3_locked,
		"stage3_groups_expired": stage3_expired,
	}

	# Per-branch stats
	branch_rows = frappe.db.sql(
		f"""
		SELECT
			i.`branch_id`,
			COUNT(*) AS `total_events`,
			SUM(CASE WHEN i.`status` IN ('RECEIVED', 'STAGE2_PROCESSING', 'STAGE2_RETRY_WAIT') THEN 1 ELSE 0 END) AS `pending_stage2`,
			SUM(CASE WHEN i.`status` IN ('STAGE2_DONE', 'STAGE3_PROCESSING', 'STAGE3_RETRY_WAIT') THEN 1 ELSE 0 END) AS `pending_stage3`,
			SUM(CASE WHEN i.`status` = 'BLOCKED_BY_DEPENDENCY' THEN 1 ELSE 0 END) AS `blocked`,
			SUM(CASE WHEN i.`status` = 'DEAD_LETTER' THEN 1 ELSE 0 END) AS `dead_letter`,
			SUM(CASE WHEN i.`status` = 'FAILED' THEN 1 ELSE 0 END) AS `failed`,
			SUM(CASE WHEN i.`status` = 'PROCESSED' THEN 1 ELSE 0 END) AS `processed`,
			MIN(CASE WHEN i.`status` NOT IN ('PROCESSED', 'FAILED', 'DEAD_LETTER') THEN i.`creation` ELSE NULL END) AS `oldest_open_dt`,
			MAX(i.`creation`) AS `last_event_dt`
		FROM `tabBranch Sync Inbox` i
		WHERE {metric_where}
		GROUP BY i.`branch_id`
		ORDER BY i.`branch_id` ASC
		""",
		metric_params,
		as_dict=True,
	)
	cursors = {}
	branch_meta = {}
	try:
		for c in frappe.db.sql("SELECT `branch_id`, `last_seq`, `min_retained_seq` FROM `jk_sync_branch_cursor`", as_dict=True):
			cursors[c["branch_id"]] = c
		for m in frappe.db.sql("SELECT `branch_id`, `branch_id` AS `branch_name`, `is_active` FROM `tabCloud Branch Master`", as_dict=True):
			branch_meta[m["branch_id"]] = m
	except Exception:
		pass

	seen_branches = set()
	per_branch: list[dict[str, Any]] = []
	for br in branch_rows:
		bid = br["branch_id"]
		seen_branches.add(bid)
		meta = branch_meta.get(bid) or {}
		cur = cursors.get(bid) or {}
		per_branch.append(
			{
				"branch_id": bid,
				"branch_name": meta.get("branch_name") or bid,
				"is_active": cint(meta.get("is_active", 1)),
				"cursor_seq": int(cur.get("last_seq") or 0),
				"total_events": int(br["total_events"] or 0),
				"pending_stage2": int(br["pending_stage2"] or 0),
				"pending_stage3": int(br["pending_stage3"] or 0),
				"blocked": int(br["blocked"] or 0),
				"dead_letter": int(br["dead_letter"] or 0),
				"failed": int(br["failed"] or 0),
				"processed": int(br["processed"] or 0),
				"oldest_pending_age_seconds": _age_seconds(br.get("oldest_open_dt"), ref_now),
				"last_event_at": _iso_dt(br.get("last_event_dt")),
			}
		)
	# Also include registered branches with 0 events if unfiltered
	if not branch_filter:
		for bid, meta in sorted(branch_meta.items()):
			if bid not in seen_branches:
				cur = cursors.get(bid) or {}
				per_branch.append(
					{
						"branch_id": bid,
						"branch_name": meta.get("branch_name") or bid,
						"is_active": cint(meta.get("is_active", 1)),
						"cursor_seq": int(cur.get("last_seq") or 0),
						"total_events": 0,
						"pending_stage2": 0,
						"pending_stage3": 0,
						"blocked": 0,
						"dead_letter": 0,
						"failed": 0,
						"processed": 0,
						"oldest_pending_age_seconds": None,
						"last_event_at": None,
					}
				)

	err_cat_rows = frappe.db.sql(
		f"SELECT COALESCE(NULLIF(`error_category`, ''), 'NONE') AS `error_category`, COUNT(*) AS `cnt` "
		f"FROM `tabBranch Sync Inbox` WHERE {metric_where} AND `status` IN ('STAGE2_RETRY_WAIT', 'STAGE3_RETRY_WAIT', 'BLOCKED_BY_DEPENDENCY', 'DEAD_LETTER', 'FAILED') "
		f"GROUP BY `error_category` ORDER BY `cnt` DESC",
		metric_params,
		as_dict=True,
	)

	# Filtered + Paginated Inbox Events (no raw payload / secrets)
	ev_where_parts = list(where_parts)
	ev_params = list(params)
	if status_filter:
		ev_where_parts.append("`status` = %s")
		ev_params.append(status_filter)
	if err_cat_filter:
		ev_where_parts.append("`error_category` = %s")
		ev_params.append(err_cat_filter)
	if filter_worker:
		ev_where_parts.append("`locked_by` = %s")
		ev_params.append(filter_worker)
	if search_filter:
		like = f"%{search_filter}%"
		ev_where_parts.append(
			"(`name` LIKE %s OR `event_id` LIKE %s OR `source_docname` LIKE %s OR `last_error_summary` LIKE %s OR `branch_id` LIKE %s)"
		)
		ev_params.extend([like, like, like, like, like])

	ev_where = " AND ".join(ev_where_parts)
	total_rows = int(
		frappe.db.sql(f"SELECT COUNT(*) FROM `tabBranch Sync Inbox` WHERE {ev_where}", tuple(ev_params))[0][0]
	)
	offset = (page - 1) * page_size
	event_rows = frappe.db.sql(
		f"""
		SELECT
			`name`, `event_id`, `branch_id`, `branch_seq_id`, `event_type`,
			`source_doctype`, `source_docname`, `status`, `failed_stage`,
			`error_category`, `last_error_summary`, `blocked_reason_summary`,
			`retry_count`, `next_retry_at`, `locked_by`, `remote_doctype`,
			`remote_docname`, `consolidated_sales_invoice`, `processed_at`, `creation`
		FROM `tabBranch Sync Inbox`
		WHERE {ev_where}
		ORDER BY `creation` DESC, `branch_seq_id` DESC
		LIMIT %s OFFSET %s
		""",
		tuple([*ev_params, page_size, offset]),
		as_dict=True,
	)
	safe_events = []
	for row in event_rows:
		safe_events.append(
			{
				"name": row["name"],
				"event_id": row["event_id"],
				"branch_id": row["branch_id"],
				"branch_seq_id": row["branch_seq_id"],
				"event_type": row["event_type"],
				"source_doctype": row["source_doctype"],
				"source_docname": row["source_docname"],
				"status": row["status"],
				"failed_stage": row["failed_stage"],
				"error_category": row["error_category"],
				"last_error_summary": redact_sensitive_text(row.get("last_error_summary"), max_len=240),
				"blocked_reason_summary": redact_sensitive_text(row.get("blocked_reason_summary"), max_len=200),
				"retry_count": int(row.get("retry_count") or 0),
				"next_retry_at": _iso_dt(row.get("next_retry_at")),
				"locked_by": row.get("locked_by"),
				"remote_doctype": row.get("remote_doctype"),
				"remote_docname": row.get("remote_docname"),
				"consolidated_sales_invoice": row.get("consolidated_sales_invoice"),
				"processed_at": _iso_dt(row.get("processed_at")),
				"creation": _iso_dt(row.get("creation")),
			}
		)

	infra = workers_info.get("infra") or check_redis_and_db_health()
	overall = compute_overall_health(
		role="CLOUD",
		sync_v2_enabled=sync_v2_enabled,
		infra=infra,
		worker_summary=workers_info.get("summary") or {},
		expired_leases=processing["expired_leases"],
		dead_letter_count=processing["dead_letter"],
		permanent_failed_count=processing["permanent_failure"],
		retry_count=processing["stage2"]["retry"] + processing["stage3"]["retry"],
		blocked_count=processing["blocked_dependency"],
		backlog_age_seconds=backlog_age_s,
		queue_stall_flags=stall_flags,
	)

	charts = _load_metrics_series(
		role="CLOUD",
		start_dt=start_dt,
		end_dt=end_dt,
		bucket_minutes=bucket_min,
		branch_id=branch_filter or None,
		event_type=event_type_filter or None,
	)

	try:
		drift = check_supervisor_drift()
	except Exception:
		drift = {"in_sync": True, "drifts": []}

	distinct_types = [
		r[0]
		for r in frappe.db.sql("SELECT DISTINCT `event_type` FROM `tabBranch Sync Inbox` ORDER BY `event_type`")
		if r[0]
	]

	return {
		"role": "CLOUD",
		"is_cloud": is_cloud,
		"sync_v2_enabled": 1 if sync_v2_enabled else 0,
		"time_range": range_label,
		"checked_at": _iso_dt(ref_now),
		"overall_health": overall,
		"alerts": _collect_cloud_alerts(overall, workers_info, processing, infra),
		"infrastructure": {
			**infra,
			"rq_available": workers_info.get("rq_available", False),
			"rq_queues": rq_queues,
			"queue_stall_flags": stall_flags,
			"supervisor_drift": drift,
		},
		"workers": {
			"summary": workers_info.get("summary") or {},
			"thresholds": workers_info.get("thresholds") or {},
			"items": filtered_workers,
			"total_unfiltered": len(all_worker_items),
		},
		"processing": processing,
		"per_branch": per_branch,
		"error_categories": err_cat_rows,
		"charts": charts,
		"events": {
			"total": total_rows,
			"page": page,
			"page_size": page_size,
			"total_pages": max(1, math.ceil(total_rows / page_size)) if total_rows else 1,
			"items": safe_events,
		},
		"filter_options": {
			"branches": sorted(list({b["branch_id"] for b in per_branch} | set(branch_meta.keys()))),
			"statuses": [
				"RECEIVED",
				"STAGE2_PROCESSING",
				"STAGE2_RETRY_WAIT",
				"STAGE2_DONE",
				"STAGE3_PROCESSING",
				"STAGE3_RETRY_WAIT",
				"BLOCKED_BY_DEPENDENCY",
				"DEAD_LETTER",
				"FAILED",
				"PROCESSED",
			],
			"event_types": distinct_types,
			"error_categories": [r["error_category"] for r in err_cat_rows if r.get("error_category") != "NONE"],
			"queues": sorted({w.get("queue_name") for w in all_worker_items if w.get("queue_name")}),
			"workers": [w.get("worker_id") for w in all_worker_items if w.get("worker_id")],
		},
	}


@frappe.whitelist()
def get_branch_dashboard_data(filters: str | dict[str, Any] | None = None) -> dict[str, Any]:
	"""Return comprehensive Local Branch Sync Dashboard data (Local Workers, Outbox Health, Charts, Drill-down)."""
	if not (
		frappe.has_permission("Branch Sync Outbox", "read")
		or frappe.has_permission("Branch Sync Config", "read")
	):
		raise frappe.PermissionError("Not permitted to view Branch Sync Dashboard.")

	f = _parse_filters(filters)
	ref_now = now_datetime()
	if not isinstance(ref_now, datetime):
		ref_now = datetime.fromisoformat(str(ref_now).replace(" ", "T"))

	start_dt, end_dt, bucket_min, range_label = _parse_time_range(f, ref_now)
	page, page_size = _clean_page_params(f)

	cfg_rows = frappe.db.sql(
		"SELECT field, value FROM `tabSingles` WHERE doctype = 'Branch Sync Config' "
		"AND field IN ('branch_id', 'is_cloud', 'sync_v2_enabled', 'cloud_url', 'last_status_cursor', 'heartbeat_timeout_seconds')"
	)
	cfg = {k: v for k, v in cfg_rows} if cfg_rows else {}
	branch_id = str(cfg.get("branch_id") or "").strip()
	is_cloud = cint(cfg.get("is_cloud", 0)) == 1
	sync_v2_enabled = cint(cfg.get("sync_v2_enabled", 0)) == 1
	cloud_url = str(cfg.get("cloud_url") or "").strip() or None
	last_cursor = str(cfg.get("last_status_cursor") or "0")

	try:
		from frappe.utils.scheduler import is_scheduler_inactive

		scheduler_enabled = not bool(is_scheduler_inactive())
	except Exception:
		scheduler_enabled = False

	rq_info = _read_rq_queue_depths()
	rq_queues = rq_info.get("queues") or {}
	workers_info = inspect_worker_health("BRANCH", rq_queue_depths=rq_queues, now_dt=ref_now)
	worker_items = workers_info.get("workers") or []

	outbox_worker = next((w for w in worker_items if w.get("worker_type") == "OUTBOX_SENDER"), None)
	poller_worker = next((w for w in worker_items if w.get("worker_type") == "STATUS_POLLER"), None)

	last_outbox_ok = get_runtime_marker(MARKER_OUTBOX_LAST_SUCCESS)
	last_poll = get_runtime_marker(MARKER_STATUS_POLL_LAST)
	last_poll_state = get_runtime_marker(MARKER_STATUS_POLL_STATE)
	last_poll_gap = get_runtime_marker(MARKER_STATUS_POLL_GAP)
	last_cloud = get_runtime_marker(MARKER_CLOUD_LAST_COMM)

	poll_meta: dict[str, Any] = {}
	if last_poll_state and last_poll_state.get("detail"):
		try:
			parsed_pm = json.loads(last_poll_state["detail"])
			if isinstance(parsed_pm, dict):
				poll_meta = parsed_pm
		except Exception:
			poll_meta = {}

	# Extract outbox_sender / status_poller extra telemetry if present in heartbeat table
	sender_extra: dict[str, Any] = {}
	if outbox_worker:
		try:
			ex_row = frappe.db.sql(
				"SELECT `extra_json` FROM `jk_sync_worker_heartbeat` WHERE `worker_id` = %s",
				(outbox_worker["worker_id"],),
			)
			if ex_row and ex_row[0][0]:
				parsed_ex = json.loads(ex_row[0][0])
				if isinstance(parsed_ex, dict):
					sender_extra = parsed_ex
		except Exception:
			sender_extra = {}

	# Build Outbox WHERE filters
	where_parts = ["1=1"]
	params: list[Any] = []
	doctype_filter = str(f.get("source_doctype") or f.get("doctype") or "").strip()
	event_type_filter = str(f.get("event_type") or "").strip()
	status_filter = str(f.get("status") or "").strip()
	err_cat_filter = str(f.get("error_category") or "").strip()
	search_filter = str(f.get("search") or "").strip()

	if doctype_filter:
		where_parts.append("`source_doctype` = %s")
		params.append(doctype_filter)
	if event_type_filter:
		where_parts.append("`event_type` = %s")
		params.append(event_type_filter)
	if start_dt is not None:
		where_parts.append("`creation` >= %s")
		params.append(start_dt)
	where_parts.append("`creation` <= %s")
	params.append(end_dt)

	metric_where = " AND ".join(where_parts)
	metric_params = tuple(params)

	status_counts = {
		str(r["status"]): int(r["cnt"])
		for r in frappe.db.sql(
			f"SELECT `status`, COUNT(*) AS `cnt` FROM `tabBranch Sync Outbox` WHERE {metric_where} GROUP BY `status`",
			metric_params,
			as_dict=True,
		)
	}
	live_counts = {
		str(r["status"]): int(r["cnt"])
		for r in frappe.db.sql(
			"SELECT `status`, COUNT(*) AS `cnt` FROM `tabBranch Sync Outbox` USE INDEX (idx_outbox_send) GROUP BY `status`",
			as_dict=True,
		)
	}

	expired_outbox_leases = int(
		frappe.db.sql(
			"SELECT COUNT(*) FROM `tabBranch Sync Outbox` USE INDEX (idx_outbox_lease) "
			"WHERE `status` = 'SENDING' AND `lease_expires_at` IS NOT NULL AND `lease_expires_at` <= %s",
			(ref_now,),
		)[0][0]
	)
	oldest_pending_row = frappe.db.sql(
		"SELECT `name`, `event_id`, `seq_id`, `source_doctype`, `source_docname`, `status`, `creation` "
		"FROM `tabBranch Sync Outbox` USE INDEX (idx_outbox_send) "
		"WHERE `status` IN ('PENDING', 'RETRY_SEND', 'RETRYABLE_FAILED', 'SENDING') "
		"ORDER BY `seq_id` ASC LIMIT 1",
		as_dict=True,
	)
	oldest_pending = None
	backlog_age_s = None
	if oldest_pending_row:
		op = oldest_pending_row[0]
		backlog_age_s = _age_seconds(op.get("creation"), ref_now)
		oldest_pending = {
			"name": op["name"],
			"event_id": op["event_id"],
			"seq_id": op["seq_id"],
			"source_doctype": op["source_doctype"],
			"source_docname": op["source_docname"],
			"status": op["status"],
			"creation": _iso_dt(op["creation"]),
			"age_seconds": backlog_age_s,
		}

	err_cat_rows = frappe.db.sql(
		f"""
		SELECT COALESCE(NULLIF(`error_category`, ''), 'NONE') AS `error_category`, COUNT(*) AS `cnt`
		FROM `tabBranch Sync Outbox`
		WHERE {metric_where} AND `status` IN ('RETRY_SEND', 'RETRYABLE_FAILED', 'PERMANENT_FAILED', 'BLOCKED_CLOUD', 'DEAD_LETTER_CLOUD')
		GROUP BY `error_category`
		ORDER BY `cnt` DESC
		""",
		metric_params,
		as_dict=True,
	)

	network_errors = 0
	auth_errors = 0
	for ec in err_cat_rows:
		cat = str(ec.get("error_category") or "")
		cnt = int(ec.get("cnt") or 0)
		if cat == "NETWORK_ERROR":
			network_errors += cnt
		elif cat.startswith("AUTH") or cat in ("UNAUTHORIZED", "FORBIDDEN", "HMAC_INVALID"):
			auth_errors += cnt

	by_doctype = frappe.db.sql(
		f"""
		SELECT
			COALESCE(NULLIF(`source_doctype`, ''), 'Unknown') AS `source_doctype`,
			COUNT(*) AS `total`,
			SUM(CASE WHEN `status` IN ('PENDING', 'SENDING', 'RETRY_SEND', 'RETRYABLE_FAILED') THEN 1 ELSE 0 END) AS `local_queue`,
			SUM(CASE WHEN `status` = 'SENT_AWAITING_PROCESSING' THEN 1 ELSE 0 END) AS `awaiting_cloud`,
			SUM(CASE WHEN `status` IN ('BLOCKED_CLOUD', 'DEAD_LETTER_CLOUD', 'PERMANENT_FAILED') THEN 1 ELSE 0 END) AS `action_required`,
			SUM(CASE WHEN `status` IN ('PROCESSED', 'SUCCESS') THEN 1 ELSE 0 END) AS `processed`
		FROM `tabBranch Sync Outbox`
		WHERE {metric_where}
		GROUP BY `source_doctype`
		ORDER BY `total` DESC
		""",
		metric_params,
		as_dict=True,
	)

	# Filtered & paginated Outbox records
	ev_where_parts = list(where_parts)
	ev_params = list(params)
	if status_filter:
		ev_where_parts.append("`status` = %s")
		ev_params.append(status_filter)
	if err_cat_filter:
		ev_where_parts.append("`error_category` = %s")
		ev_params.append(err_cat_filter)
	if search_filter:
		like = f"%{search_filter}%"
		ev_where_parts.append(
			"(`name` LIKE %s OR `event_id` LIKE %s OR `source_docname` LIKE %s OR `last_error_summary` LIKE %s OR `cloud_docname` LIKE %s)"
		)
		ev_params.extend([like, like, like, like, like])

	ev_where = " AND ".join(ev_where_parts)
	total_rows = int(
		frappe.db.sql(f"SELECT COUNT(*) FROM `tabBranch Sync Outbox` WHERE {ev_where}", tuple(ev_params))[0][0]
	)
	offset = (page - 1) * page_size
	outbox_rows = frappe.db.sql(
		f"""
		SELECT
			`name`, `event_id`, `seq_id`, `branch_id`, `event_type`,
			`source_doctype`, `source_docname`, `status`, `cloud_status`,
			`error_category`, `last_error_summary`, `retry_count`, `next_retry_at`,
			`sent_at`, `completed_at`, `cloud_docname`, `consolidated_sales_invoice`, `creation`
		FROM `tabBranch Sync Outbox`
		WHERE {ev_where}
		ORDER BY `seq_id` DESC, `creation` DESC
		LIMIT %s OFFSET %s
		""",
		tuple([*ev_params, page_size, offset]),
		as_dict=True,
	)
	safe_events = []
	for row in outbox_rows:
		safe_events.append(
			{
				"name": row["name"],
				"event_id": row["event_id"],
				"seq_id": row["seq_id"],
				"branch_id": row["branch_id"],
				"event_type": row["event_type"],
				"source_doctype": row["source_doctype"],
				"source_docname": row["source_docname"],
				"status": row["status"],
				"cloud_status": row["cloud_status"],
				"error_category": row["error_category"],
				"last_error_summary": redact_sensitive_text(row.get("last_error_summary"), max_len=240),
				"retry_count": int(row.get("retry_count") or 0),
				"next_retry_at": _iso_dt(row.get("next_retry_at")),
				"sent_at": _iso_dt(row.get("sent_at")),
				"completed_at": _iso_dt(row.get("completed_at")),
				"cloud_docname": row.get("cloud_docname"),
				"consolidated_sales_invoice": row.get("consolidated_sales_invoice"),
				"creation": _iso_dt(row.get("creation")),
			}
		)

	outbox_health = {
		"pending": live_counts.get("PENDING", 0),
		"sending": live_counts.get("SENDING", 0),
		"retry_send": live_counts.get("RETRY_SEND", 0) + live_counts.get("RETRYABLE_FAILED", 0),
		"sent_awaiting": live_counts.get("SENT_AWAITING_PROCESSING", 0),
		"blocked_cloud": live_counts.get("BLOCKED_CLOUD", 0),
		"dead_letter_cloud": live_counts.get("DEAD_LETTER_CLOUD", 0),
		"permanent_failed": live_counts.get("PERMANENT_FAILED", 0),
		"processed": status_counts.get("PROCESSED", 0) + status_counts.get("SUCCESS", 0),
		"live_processed_total": live_counts.get("PROCESSED", 0) + live_counts.get("SUCCESS", 0),
		"total_in_range": sum(status_counts.values()),
		"expired_leases": expired_outbox_leases,
		"oldest_pending": oldest_pending,
		"backlog_age_seconds": backlog_age_s,
	}

	infra = workers_info.get("infra") or check_redis_and_db_health()
	poll_err = str(poll_meta.get("state") or "").upper() in ("AUTH_FAILURE", "INVALID_CURSOR", "ERROR", "GAP")
	overall = compute_overall_health(
		role="BRANCH",
		sync_v2_enabled=sync_v2_enabled,
		infra=infra,
		worker_summary=workers_info.get("summary") or {},
		expired_leases=expired_outbox_leases,
		dead_letter_count=outbox_health["dead_letter_cloud"],
		permanent_failed_count=outbox_health["permanent_failed"],
		retry_count=outbox_health["retry_send"],
		blocked_count=outbox_health["blocked_cloud"],
		backlog_age_seconds=backlog_age_s,
		status_poll_error=poll_err,
	)

	charts = _load_metrics_series(
		role="BRANCH",
		start_dt=start_dt,
		end_dt=end_dt,
		bucket_minutes=bucket_min,
		branch_id=branch_id or None,
		event_type=event_type_filter or None,
	)

	try:
		drift = check_supervisor_drift()
	except Exception:
		drift = {"in_sync": True, "drifts": []}

	readiness = check_sync_readiness()
	distinct_doctypes = [
		r[0]
		for r in frappe.db.sql(
			"SELECT DISTINCT `source_doctype` FROM `tabBranch Sync Outbox` WHERE `source_doctype` IS NOT NULL ORDER BY `source_doctype`"
		)
		if r[0]
	]
	distinct_types = [
		r[0]
		for r in frappe.db.sql("SELECT DISTINCT `event_type` FROM `tabBranch Sync Outbox` ORDER BY `event_type`")
		if r[0]
	]

	alerts: list[dict[str, str]] = []
	for rsn in overall.get("reasons") or []:
		if overall["status"] in ("CRITICAL", "OFFLINE"):
			alerts.append({"level": "danger", "title": overall["status"], "message": rsn})
		elif overall["status"] == "DEGRADED":
			alerts.append({"level": "warning", "title": "DEGRADED", "message": rsn})
	if network_errors > 0:
		g = OPERATOR_GUIDANCE["NETWORK_OUTAGE"]
		alerts.append({"level": "warning", "title": g["symptom"], "message": g["action"]})
	if auth_errors > 0:
		g = OPERATOR_GUIDANCE["AUTH_FAILURE"]
		alerts.append({"level": "danger", "title": g["symptom"], "message": g["action"]})
	if poll_err:
		g = OPERATOR_GUIDANCE["STATUS_POLL_FAILURE"]
		alerts.append({"level": "warning", "title": g["symptom"], "message": g["action"]})

	return {
		"role": "BRANCH",
		"branch_id": branch_id,
		"is_cloud": is_cloud,
		"sync_v2_enabled": 1 if sync_v2_enabled else 0,
		"cloud_url": cloud_url,
		"time_range": range_label,
		"checked_at": _iso_dt(ref_now),
		"overall_health": overall,
		"alerts": alerts,
		"infrastructure": {
			**infra,
			"scheduler_enabled": scheduler_enabled,
			"rq_available": workers_info.get("rq_available", False),
			"rq_queues": rq_queues,
			"supervisor_drift": drift,
		},
		"local_workers": {
			"summary": workers_info.get("summary") or {},
			"items": worker_items,
			"outbox_sender": {
				"status": (outbox_worker or {}).get("health_status") or "UNKNOWN",
				"online_status": (outbox_worker or {}).get("online_status") or "OFFLINE",
				"activity_status": (outbox_worker or {}).get("activity_status") or "UNKNOWN",
				"last_heartbeat_at": (outbox_worker or {}).get("last_heartbeat_at"),
				"uptime_seconds": (outbox_worker or {}).get("uptime_seconds"),
				"last_success_at": _iso_dt(last_outbox_ok.get("updated_at")) if last_outbox_ok else None,
				"current_batch_id": (outbox_worker or {}).get("current_job_id"),
				"current_batch_size": sender_extra.get("current_batch_size") or sender_extra.get("last_batch_size"),
				"last_batch_result": sender_extra.get("last_batch_result"),
				"last_error": (outbox_worker or {}).get("last_error"),
			},
			"status_poller": {
				"status": (poller_worker or {}).get("health_status") or "UNKNOWN",
				"online_status": (poller_worker or {}).get("online_status") or "OFFLINE",
				"last_heartbeat_at": (poller_worker or {}).get("last_heartbeat_at"),
				"uptime_seconds": (poller_worker or {}).get("uptime_seconds"),
				"last_poll_at": _iso_dt(last_poll.get("updated_at")) if last_poll else None,
				"last_cursor": last_cursor,
				"poll_state": poll_meta,
				"gap_warning": redact_sensitive_text(last_poll_gap.get("detail"), max_len=300) if last_poll_gap else None,
				"last_error": (poller_worker or {}).get("last_error"),
			},
			"last_cloud_comm_at": _iso_dt(last_cloud.get("updated_at")) if last_cloud else None,
			"network_errors": network_errors,
			"auth_errors": auth_errors,
		},
		"outbox_health": outbox_health,
		"error_categories": err_cat_rows,
		"by_doctype": by_doctype,
		"charts": charts,
		"events": {
			"total": total_rows,
			"page": page,
			"page_size": page_size,
			"total_pages": max(1, math.ceil(total_rows / page_size)) if total_rows else 1,
			"items": safe_events,
		},
		"filter_options": {
			"doctypes": distinct_doctypes,
			"event_types": distinct_types,
			"statuses": [
				"PENDING",
				"SENDING",
				"RETRY_SEND",
				"RETRYABLE_FAILED",
				"SENT_AWAITING_PROCESSING",
				"BLOCKED_CLOUD",
				"DEAD_LETTER_CLOUD",
				"PERMANENT_FAILED",
				"PROCESSED",
			],
			"error_categories": [r["error_category"] for r in err_cat_rows if r.get("error_category") != "NONE"],
		},
		"readiness": readiness,
	}


@frappe.whitelist()
def get_sync_event_detail(doctype: str, name: str) -> dict[str, Any]:
	"""Return sanitized diagnostic drill-down for one Inbox or Outbox record (never returns raw payload or secrets)."""
	if doctype not in ("Branch Sync Inbox", "Branch Sync Outbox"):
		frappe.throw("Invalid Sync DocType.", frappe.ValidationError)
	if not frappe.has_permission(doctype, "read"):
		raise frappe.PermissionError(f"Not permitted to view {doctype} diagnostics.")

	if doctype == "Branch Sync Inbox":
		fields = [
			"name",
			"event_id",
			"branch_id",
			"branch_seq_id",
			"event_type",
			"source_doctype",
			"source_docname",
			"status",
			"failed_stage",
			"resume_status",
			"remote_doctype",
			"remote_docname",
			"consolidated_sales_invoice",
			"error_category",
			"last_error_summary",
			"blocked_reason_summary",
			"error_history",
			"error_log",
			"retry_count",
			"next_retry_at",
			"locked_by",
			"processed_at",
			"creation",
		]
	else:
		fields = [
			"name",
			"event_id",
			"seq_id",
			"branch_id",
			"event_type",
			"source_doctype",
			"source_docname",
			"status",
			"cloud_status",
			"cloud_docname",
			"consolidated_sales_invoice",
			"error_category",
			"last_error_summary",
			"error_history",
			"error_log",
			"retry_count",
			"next_retry_at",
			"sent_at",
			"completed_at",
			"creation",
		]

	doc = frappe.db.get_value(doctype, name, fields, as_dict=True)
	if not doc:
		frappe.throw(f"{doctype} {name} not found.", frappe.DoesNotExistError)

	result: dict[str, Any] = {"doctype": doctype}
	for k, v in doc.items():
		if k in ("last_error_summary", "blocked_reason_summary", "error_history", "error_log"):
			result[k] = redact_sensitive_text(v, max_len=2000) if v else None
		elif isinstance(v, datetime):
			result[k] = _iso_dt(v)
		else:
			result[k] = v
	return result
