"""Operational monitoring, indexed backlog health metrics, runbook guidance, and cooldown alerting (Phase E)."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta
from typing import Any

import frappe
from frappe.utils import cint, now_datetime

from jk_sync.sync.runtime_locks import (
	acquire_runtime_lease,
	get_runtime_marker,
	record_runtime_marker,
	redact_sensitive_text,
	release_runtime_lease,
)

MARKER_ALERT_COOLDOWN = "telemetry:last_alert_emit"
MARKER_OUTBOX_LAST_SUCCESS = "telemetry:outbox_last_success"
MARKER_STATUS_POLL_LAST = "telemetry:status_poll_last"
MARKER_STATUS_POLL_STATE = "telemetry:status_poll_state"
MARKER_STATUS_POLL_GAP = "telemetry:status_poll_gap"
MARKER_CLOUD_LAST_COMM = "telemetry:cloud_last_comm"

OPERATOR_GUIDANCE: dict[str, dict[str, str]] = {
	"NETWORK_OUTAGE": {
		"symptom": "Multiple Outbox events in RETRY_SEND with NETWORK_ERROR.",
		"action": "Verify branch internet link and Cloud URL reachability; Outbox V2 preserves sequences and retries automatically.",
	},
	"AUTH_FAILURE": {
		"symptom": "Outbox events in PERMANENT_FAILED with error_category AUTH_ERROR.",
		"action": "Verify Branch Sync Config.branch_id / api_secret matches Cloud Branch Master; rotate secret if mismatched, then Bulk Retry.",
	},
	"QUEUE_OUTAGE": {
		"symptom": "Redis/RQ unavailable or dedicated workers jk_sync_stage2 / jk_sync_stage3 stopped.",
		"action": "Check redis_queue, Procfile/supervisor worker_jk_sync_stage2 and worker_jk_sync_stage3; fallback cron sweep recovers queued Inbox work.",
	},
	"STUCK_LEASE": {
		"symptom": "Expired SENDING, STAGE2_PROCESSING, STAGE3_PROCESSING, or LOCKED Stage 3 group leases.",
		"action": "Confirm worker processes are alive; run recover_expired_outbox_leases / scheduled fallbacks; fencing prevents duplicate execution.",
	},
	"DEPENDENCY_FAILURE": {
		"symptom": "Events in BLOCKED_BY_DEPENDENCY or BLOCKED_CLOUD.",
		"action": "Inspect blocked_reason_summary to locate the upstream DEAD_LETTER event, fix/reopen upstream first (L10 unblocks children).",
	},
	"STOCK_SHORTAGE": {
		"symptom": "Stage 3 POS/Sales stock submission exhausted temporary shortage retries and moved to DEAD_LETTER.",
		"action": "Inspect error_history & required Bin qty in the target warehouse; post/sync Stock Entry or Purchase Receipt, then reopen the DEAD_LETTER Inbox row.",
	},
	"DEAD_LETTER_EVENT": {
		"symptom": "Events in DEAD_LETTER / DEAD_LETTER_CLOUD.",
		"action": "Inspect error_history & last_error_summary; resolve underlying master/validation issue before explicit System Manager Bulk Retry.",
	},
	"STATUS_POLL_FAILURE": {
		"symptom": "Status feedback polling is failing, stale, reporting INVALID_CURSOR/AUTH_FAILURE, or recovering from CURSOR_GAP.",
		"action": "Check scheduled_poll_status_feedback execution, Cloud get_branch_status_updates / reconcile_branch_outbox_states connectivity, HMAC credentials, and cursor state.",
	},
	"SYNC_DISABLED": {
		"symptom": "Branch Sync Config.sync_v2_enabled = 0.",
		"action": "Sync V2 pipelines remain intentionally idle when sync_v2_enabled=0.",
	},
}


def _iso_dt(value: Any) -> str | None:
	if value is None:
		return None
	if isinstance(value, datetime):
		return value.strftime("%Y-%m-%d %H:%M:%S")
	return str(value)


def _age_seconds(older: Any, ref_now: datetime) -> int | None:
	if older is None:
		return None
	dt = older if isinstance(older, datetime) else datetime.fromisoformat(str(older).replace(" ", "T"))
	return max(0, int((ref_now - dt).total_seconds()))


def _read_rq_queue_depths() -> dict[str, Any]:
	try:
		from frappe.utils.background_jobs import get_queue, get_queues_timeout

		configured_queues = set(get_queues_timeout())
		depths: dict[str, Any] = {}
		for qname in ("default", "short", "jk_sync_stage2", "jk_sync_stage3"):
			if qname not in configured_queues:
				depths[qname] = None
				continue
			try:
				q = get_queue(qname)
				depths[qname] = int(q.count)
			except Exception:
				depths[qname] = None
		return {"available": any(v is not None for v in depths.values()), "queues": depths}
	except Exception as exc:
		return {"available": False, "error": redact_sensitive_text(str(exc), max_len=200), "queues": {}}


@frappe.whitelist()
def get_sync_health_summary() -> dict[str, Any]:
	"""Return indexed synchronization backlog, lease, age, queue, and operator guidance metrics."""
	if not (
		frappe.has_permission("Branch Sync Outbox", "read")
		or frappe.has_permission("Branch Sync Inbox", "read")
	):
		raise frappe.PermissionError("Not permitted to view sync monitoring summary.")

	now_dt = now_datetime()
	if not isinstance(now_dt, datetime):
		now_dt = datetime.fromisoformat(str(now_dt).replace(" ", "T"))

	cfg_rows = frappe.db.sql(
		"SELECT field, value FROM `tabSingles` WHERE doctype = 'Branch Sync Config' "
		"AND field IN ('branch_id', 'is_cloud', 'sync_v2_enabled', 'batch_size', 'last_status_cursor')"
	)
	cfg = {f: v for f, v in cfg_rows} if cfg_rows else {}

	outbox_by_status = {
		r["status"]: int(r["cnt"])
		for r in frappe.db.sql(
			"SELECT `status`, COUNT(*) AS `cnt` FROM `tabBranch Sync Outbox` USE INDEX (idx_outbox_send) GROUP BY `status`",
			as_dict=True,
		)
	}
	expired_outbox_leases = int(
		frappe.db.sql(
			"SELECT COUNT(*) FROM `tabBranch Sync Outbox` USE INDEX (idx_outbox_lease) "
			"WHERE `status` = 'SENDING' AND `lease_expires_at` IS NOT NULL AND `lease_expires_at` <= %s",
			(now_dt,),
		)[0][0]
	)
	oldest_pending_outbox_row = frappe.db.sql(
		"SELECT MIN(`creation`) FROM `tabBranch Sync Outbox` USE INDEX (idx_outbox_send) "
		"WHERE `status` IN ('PENDING', 'RETRY_SEND', 'RETRYABLE_FAILED')"
	)
	oldest_pending_outbox_dt = oldest_pending_outbox_row[0][0] if oldest_pending_outbox_row else None

	inbox_by_status = {
		r["status"]: int(r["cnt"])
		for r in frappe.db.sql(
			"SELECT `status`, COUNT(*) AS `cnt` FROM `tabBranch Sync Inbox` GROUP BY `status`",
			as_dict=True,
		)
	}
	expired_inbox_leases = int(
		frappe.db.sql(
			"SELECT COUNT(*) FROM `tabBranch Sync Inbox` USE INDEX (idx_inbox_lease_scan) "
			"WHERE `status` IN ('STAGE2_PROCESSING', 'STAGE3_PROCESSING') "
			"AND `lease_expires_at` IS NOT NULL AND `lease_expires_at` <= %s",
			(now_dt,),
		)[0][0]
	)
	oldest_inbox_received_row = frappe.db.sql(
		"SELECT MIN(`creation`) FROM `tabBranch Sync Inbox` WHERE `status` IN ('RECEIVED', 'STAGE2_RETRY_WAIT')"
	)
	oldest_inbox_received_dt = oldest_inbox_received_row[0][0] if oldest_inbox_received_row else None

	stage3_groups_locked = int(
		frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage3_group` WHERE `status` = 'LOCKED'")[0][0]
	)
	stage3_groups_expired = int(
		frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_stage3_group` WHERE `status` = 'LOCKED' AND `lease_expires_at` <= %s",
			(now_dt,),
		)[0][0]
	)
	active_stage2_leases = int(
		frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE `lease_expires_at` > %s",
			(now_dt,),
		)[0][0]
	)

	rq_info = _read_rq_queue_depths()

	last_outbox_ok = get_runtime_marker(MARKER_OUTBOX_LAST_SUCCESS)
	last_poll = get_runtime_marker(MARKER_STATUS_POLL_LAST)
	last_poll_state_marker = get_runtime_marker(MARKER_STATUS_POLL_STATE)
	last_poll_gap_marker = get_runtime_marker(MARKER_STATUS_POLL_GAP)
	last_cloud = get_runtime_marker(MARKER_CLOUD_LAST_COMM)

	poll_meta: dict[str, Any] = {}
	if last_poll_state_marker and last_poll_state_marker.get("detail"):
		try:
			parsed_poll = json.loads(last_poll_state_marker["detail"])
			if isinstance(parsed_poll, dict):
				poll_meta = parsed_poll
		except Exception:
			poll_meta = {}

	gap_meta: dict[str, Any] = {}
	if last_poll_gap_marker and last_poll_gap_marker.get("detail"):
		try:
			parsed_gap = json.loads(last_poll_gap_marker["detail"])
			if isinstance(parsed_gap, dict):
				gap_meta = parsed_gap
		except Exception:
			gap_meta = {}

	poll_streak = max(0, int(poll_meta.get("k") or 0))
	poll_state = str(poll_meta.get("s") or "")
	poll_category = str(poll_meta.get("c") or "")
	poll_cursor = int(poll_meta.get("cur") if poll_meta.get("cur") is not None else (cfg.get("last_status_cursor") or 0))
	poll_gap_active = bool(gap_meta) or bool(poll_meta.get("g"))
	poll_last_at = (
		last_poll["updated_at"]
		if last_poll and last_poll.get("updated_at")
		else (last_poll_state_marker.get("updated_at") if last_poll_state_marker else None)
	)
	poll_age_seconds = _age_seconds(last_poll["updated_at"], now_dt) if last_poll and last_poll.get("updated_at") else None
	poll_state_age_seconds = _age_seconds(poll_last_at, now_dt)

	is_cloud_flag = cint(cfg.get("is_cloud", 0)) == 1
	is_v2_enabled = cint(cfg.get("sync_v2_enabled", 0)) == 1
	if is_cloud_flag:
		effective_poll_state = "NOT_APPLICABLE_CLOUD"
	elif not is_v2_enabled and not poll_state:
		effective_poll_state = "DISABLED"
	elif poll_state in ("AUTH_FAILURE", "INVALID_CURSOR", "CURSOR_GAP", "NETWORK_FAILURE", "ERROR") or poll_streak > 0:
		effective_poll_state = poll_state or "ERROR"
	elif is_v2_enabled and (poll_age_seconds is None or poll_age_seconds > 300):
		effective_poll_state = "NOT_RUNNING" if last_poll is None else "STALE"
	else:
		effective_poll_state = poll_state or "HEALTHY_IDLE"

	auth_failures = int(
		frappe.db.sql(
			"SELECT COUNT(*) FROM `tabBranch Sync Outbox` USE INDEX (idx_outbox_send) "
			"WHERE `status` = 'PERMANENT_FAILED' AND `error_category` = 'AUTH_ERROR'"
		)[0][0]
	)
	stock_shortage_dlqs = int(
		frappe.db.sql(
			"SELECT COUNT(*) FROM `tabBranch Sync Inbox` "
			"WHERE `status` = 'DEAD_LETTER' AND `error_category` = 'TRANSIENT_STOCK_SHORTAGE'"
		)[0][0]
	)

	outbox_metrics = {
		"pending": outbox_by_status.get("PENDING", 0),
		"sending": outbox_by_status.get("SENDING", 0),
		"sent_awaiting_processing": outbox_by_status.get("SENT_AWAITING_PROCESSING", 0),
		"retry_backlog": outbox_by_status.get("RETRY_SEND", 0) + outbox_by_status.get("RETRYABLE_FAILED", 0),
		"permanent_failed": outbox_by_status.get("PERMANENT_FAILED", 0),
		"blocked_cloud": outbox_by_status.get("BLOCKED_CLOUD", 0),
		"dead_letter_cloud": outbox_by_status.get("DEAD_LETTER_CLOUD", 0),
		"processed": outbox_by_status.get("PROCESSED", 0) + outbox_by_status.get("SUCCESS", 0),
		"expired_leases": expired_outbox_leases,
		"auth_failures": auth_failures,
		"oldest_pending_age_seconds": _age_seconds(oldest_pending_outbox_dt, now_dt),
	}

	inbox_metrics = {
		"received": inbox_by_status.get("RECEIVED", 0),
		"stage2_processing": inbox_by_status.get("STAGE2_PROCESSING", 0),
		"stage2_retry_wait": inbox_by_status.get("STAGE2_RETRY_WAIT", 0),
		"stage2_done": inbox_by_status.get("STAGE2_DONE", 0),
		"stage3_processing": inbox_by_status.get("STAGE3_PROCESSING", 0),
		"stage3_retry_wait": inbox_by_status.get("STAGE3_RETRY_WAIT", 0),
		"stage2_backlog": inbox_by_status.get("RECEIVED", 0) + inbox_by_status.get("STAGE2_RETRY_WAIT", 0),
		"stage3_backlog": inbox_by_status.get("STAGE2_DONE", 0) + inbox_by_status.get("STAGE3_RETRY_WAIT", 0),
		"blocked_by_dependency": inbox_by_status.get("BLOCKED_BY_DEPENDENCY", 0),
		"dead_letter": inbox_by_status.get("DEAD_LETTER", 0),
		"stock_shortage_dead_letters": stock_shortage_dlqs,
		"processed": inbox_by_status.get("PROCESSED", 0),
		"expired_leases": expired_inbox_leases,
		"stage3_groups_locked": stage3_groups_locked,
		"stage3_groups_expired": stage3_groups_expired,
		"active_stage2_worker_leases": active_stage2_leases,
		"oldest_received_age_seconds": _age_seconds(oldest_inbox_received_dt, now_dt),
	}

	status_poll_metrics = {
		"state": effective_poll_state,
		"consecutive_failures": poll_streak,
		"last_category": poll_category or None,
		"last_events_count": int(poll_meta.get("e") or 0) if poll_meta else 0,
		"cursor": poll_cursor,
		"cursor_gap_detected": poll_gap_active,
		"gap_detail": gap_meta or None,
		"stale_seconds": poll_age_seconds if poll_age_seconds is not None else poll_state_age_seconds,
		"last_error_summary": poll_meta.get("m") or None,
	}

	active_issues: list[str] = []
	if not is_v2_enabled:
		active_issues.append("SYNC_DISABLED")
	if auth_failures > 0:
		active_issues.append("AUTH_FAILURE")
	if not rq_info.get("available"):
		active_issues.append("QUEUE_OUTAGE")
	if expired_outbox_leases > 0 or expired_inbox_leases > 0 or stage3_groups_expired > 0:
		active_issues.append("STUCK_LEASE")
	if stock_shortage_dlqs > 0:
		active_issues.append("STOCK_SHORTAGE")
	if inbox_metrics["dead_letter"] > 0 or outbox_metrics["dead_letter_cloud"] > 0:
		active_issues.append("DEAD_LETTER_EVENT")
	if inbox_metrics["blocked_by_dependency"] > 0 or outbox_metrics["blocked_cloud"] > 0:
		active_issues.append("DEPENDENCY_FAILURE")
	if outbox_metrics["oldest_pending_age_seconds"] and outbox_metrics["oldest_pending_age_seconds"] > 1800 and outbox_metrics["retry_backlog"] > 0:
		active_issues.append("NETWORK_OUTAGE")
	if not is_cloud_flag and (
		poll_streak > 0
		or poll_gap_active
		or effective_poll_state in ("AUTH_FAILURE", "INVALID_CURSOR", "CURSOR_GAP", "NETWORK_FAILURE", "ERROR")
		or (is_v2_enabled and effective_poll_state in ("STALE", "NOT_RUNNING"))
	):
		active_issues.append("STATUS_POLL_FAILURE")

	critical_keys = {"AUTH_FAILURE", "QUEUE_OUTAGE"}
	status_poll_critical = "STATUS_POLL_FAILURE" in active_issues and (
		effective_poll_state in ("AUTH_FAILURE", "INVALID_CURSOR", "CURSOR_GAP") or poll_streak >= 3
	)
	if any(k in critical_keys for k in active_issues) or status_poll_critical or inbox_metrics["dead_letter"] > 10:
		overall_status = "CRITICAL"
	elif any(k != "SYNC_DISABLED" for k in active_issues):
		overall_status = "WARNING"
	else:
		overall_status = "OK"

	return {
		"overall_status": overall_status,
		"checked_at": _iso_dt(now_dt),
		"config": {
			"branch_id": cfg.get("branch_id"),
			"is_cloud": cint(cfg.get("is_cloud", 0)),
			"sync_v2_enabled": cint(cfg.get("sync_v2_enabled", 0)),
			"batch_size": cint(cfg.get("batch_size", 100)),
			"last_status_cursor": int(cfg.get("last_status_cursor", 0) or 0),
		},
		"outbox": outbox_metrics,
		"inbox": inbox_metrics,
		"status_poll": status_poll_metrics,
		"rq": rq_info,
		"timestamps": {
			"last_outbox_success_at": _iso_dt(last_outbox_ok["updated_at"]) if last_outbox_ok else None,
			"last_status_poll_at": _iso_dt(last_poll["updated_at"]) if last_poll else None,
			"last_cloud_comm_at": _iso_dt(last_cloud["updated_at"]) if last_cloud else None,
		},
		"active_issues": active_issues,
		"guidance": {k: OPERATOR_GUIDANCE[k] for k in active_issues if k in OPERATOR_GUIDANCE},
	}


def check_sync_health_alerts(*, alert_cooldown_seconds: int = 900) -> dict[str, Any]:
	"""Emit structured cooldown-throttled alerts for actionable failures (suppressing normal retries)."""
	summary = get_sync_health_summary()
	actionable = [k for k in summary["active_issues"] if k != "SYNC_DISABLED"]
	if not actionable:
		return {"alerted": False, "overall_status": summary["overall_status"], "issues": []}

	now_dt = now_datetime()
	if not isinstance(now_dt, datetime):
		now_dt = datetime.fromisoformat(str(now_dt).replace(" ", "T"))

	last_alert = get_runtime_marker(MARKER_ALERT_COOLDOWN)
	if last_alert and last_alert.get("updated_at"):
		age = _age_seconds(last_alert["updated_at"], now_dt)
		if age is not None and age < int(alert_cooldown_seconds):
			return {
				"alerted": False,
				"suppressed_by_cooldown": True,
				"overall_status": summary["overall_status"],
				"issues": actionable,
			}

	payload = {
		"overall_status": summary["overall_status"],
		"issues": actionable,
		"outbox": summary["outbox"],
		"inbox": summary["inbox"],
		"guidance": summary["guidance"],
	}
	frappe.log_error(
		title=f"JK Sync Alert ({summary['overall_status']}): {', '.join(actionable)}",
		message=redact_sensitive_text(json.dumps(payload, indent=2, default=str), max_len=3500) or "",
	)
	record_runtime_marker(MARKER_ALERT_COOLDOWN, ",".join(actionable), now_dt=now_dt)
	frappe.db.commit()
	return {"alerted": True, "overall_status": summary["overall_status"], "issues": actionable}


def scheduled_health_check() -> dict[str, Any]:
	"""Scheduled bounded health monitor (no-op unless Sync V2 is enabled)."""
	cfg = frappe.db.get_singles_dict("Branch Sync Config") or {}
	if cint(cfg.get("sync_v2_enabled") or 0) != 1:
		return {"skipped": True, "reason": "SYNC_V2_DISABLED"}

	owner_id = f"mon-{frappe.generate_hash(length=8)}"
	tok = str(uuid.uuid4())
	lease = acquire_runtime_lease("sync_health_monitor", owner_id, tok, lease_seconds=60)
	if not lease.get("acquired"):
		return {"skipped": True, "reason": "MONITOR_LOCK_HELD"}

	fv = int(lease["fence_version"])
	try:
		return check_sync_health_alerts()
	finally:
		release_runtime_lease("sync_health_monitor", owner_id, tok, fv)


@frappe.whitelist()
def check_sync_readiness() -> dict[str, Any]:
	"""Audit Cloud or Branch deployment configuration, user/warehouse mappings, and worker readiness."""
	if not (
		frappe.has_permission("Branch Sync Outbox", "read")
		or frappe.has_permission("Branch Sync Inbox", "read")
	):
		raise frappe.PermissionError("Not permitted to run sync readiness check.")

	cfg_rows = frappe.db.sql(
		"SELECT field, value FROM `tabSingles` WHERE doctype = 'Branch Sync Config'"
	)
	cfg = {f: v for f, v in cfg_rows} if cfg_rows else {}
	is_cloud = cint(cfg.get("is_cloud", 0)) == 1
	v2_enabled = cint(cfg.get("sync_v2_enabled", 0)) == 1
	branch_id = str(cfg.get("branch_id") or "").strip()
	cloud_url = str(cfg.get("cloud_url") or "").strip()
	api_key = str(cfg.get("api_key") or "").strip()

	blockers: list[str] = []
	warnings: list[str] = []

	if not branch_id:
		blockers.append("Branch Sync Config.branch_id is empty.")
	if not v2_enabled:
		warnings.append("Branch Sync Config.sync_v2_enabled is 0 (Sync V2 idle).")

	scheduler_enabled = cint(frappe.db.get_single_value("System Settings", "enable_scheduler") or 0) == 1
	if not scheduler_enabled:
		blockers.append("System Settings.enable_scheduler is disabled (0).")

	pos_profile_users = frappe.db.sql(
		"""
		SELECT DISTINCT ppu.`user`, pp.`name` AS `pos_profile`, u.`branch_id`, u.`enabled`
		FROM `tabPOS Profile User` ppu
		INNER JOIN `tabPOS Profile` pp ON pp.`name` = ppu.`parent` AND pp.`disabled` = 0
		LEFT JOIN `tabUser` u ON u.`name` = ppu.`user`
		ORDER BY ppu.`user` ASC
		""",
		as_dict=True,
	)
	pos_profile_warehouses = frappe.db.sql(
		"""
		SELECT DISTINCT pp.`warehouse`, pp.`name` AS `pos_profile`, w.`branch_id`
		FROM `tabPOS Profile` pp
		LEFT JOIN `tabWarehouse` w ON w.`name` = pp.`warehouse`
		WHERE pp.`disabled` = 0 AND pp.`warehouse` IS NOT NULL AND pp.`warehouse` != ''
		ORDER BY pp.`warehouse` ASC
		""",
		as_dict=True,
	)

	unmapped_users: list[dict[str, Any]] = []
	for row in pos_profile_users:
		u_branch = str(row.get("branch_id") or "").strip()
		if cint(row.get("enabled")) != 1:
			continue
		if not u_branch or (not is_cloud and branch_id and u_branch != branch_id):
			unmapped_users.append(
				{
					"user": row.get("user"),
					"pos_profile": row.get("pos_profile"),
					"user_branch_id": u_branch or None,
				}
			)

	unmapped_warehouses = [
		{"warehouse": r.get("warehouse"), "pos_profile": r.get("pos_profile")}
		for r in pos_profile_warehouses
		if not str(r.get("branch_id") or "").strip()
	]

	if unmapped_users:
		warnings.append(
			f"{len(unmapped_users)} active POS Profile user(s) have missing or mismatched User.branch_id."
		)
	if unmapped_warehouses:
		warnings.append(
			f"{len(unmapped_warehouses)} active POS Profile warehouse(s) are missing Warehouse.branch_id."
		)

	role_checks: dict[str, Any] = {}
	if is_cloud:
		active_branches = frappe.db.sql(
			"SELECT `branch_id`, `api_key`, `is_active` FROM `tabCloud Branch Master`",
			as_dict=True,
		)
		active_count = sum(1 for b in active_branches if cint(b.get("is_active")) == 1)
		if active_count == 0:
			blockers.append("No active records found in Cloud Branch Master.")
		conf_workers = (frappe.get_site_config() or {}).get("workers") or {}
		stage2_cfg = conf_workers.get("jk_sync_stage2") if isinstance(conf_workers, dict) else None
		stage3_cfg = conf_workers.get("jk_sync_stage3") if isinstance(conf_workers, dict) else None
		if not stage2_cfg or not stage3_cfg:
			warnings.append("Site/common config missing explicit 'workers.jk_sync_stage2' / 'jk_sync_stage3' timeouts.")
		role_checks = {
			"active_cloud_branches": active_count,
			"total_cloud_branches": len(active_branches),
			"workers_configured": {"jk_sync_stage2": bool(stage2_cfg), "jk_sync_stage3": bool(stage3_cfg)},
		}
	else:
		if branch_id.lower() == "cloud":
			blockers.append("Branch node has branch_id='cloud'; must match assigned branch ID in Cloud Branch Master.")
		if not cloud_url:
			blockers.append("Branch Sync Config.cloud_url is empty.")
		if not api_key:
			blockers.append("Branch Sync Config.api_key is empty.")
		try:
			secret_present = bool(frappe.get_single("Branch Sync Config").get_password("api_secret", raise_exception=False))
		except Exception:
			secret_present = False
		if not secret_present:
			blockers.append("Branch Sync Config.api_secret is empty.")
		seq_exists = bool(
			frappe.db.sql(
				"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'jk_sync_local_outbox_seq'"
			)
		)
		if not seq_exists:
			blockers.append("jk_sync_local_outbox_seq table/sequence is missing (run bench migrate).")
		default_company = str(frappe.db.get_single_value("Global Defaults", "default_company") or "").strip()
		if not default_company:
			warnings.append("Global Defaults.default_company is not set.")
		role_checks = {
			"cloud_url_configured": bool(cloud_url),
			"api_key_configured": bool(api_key),
			"api_secret_configured": secret_present,
			"outbox_sequence_present": seq_exists,
			"default_company": default_company or None,
		}

	return {
		"ready": len(blockers) == 0,
		"role": "cloud" if is_cloud else "branch",
		"branch_id": branch_id or None,
		"sync_v2_enabled": 1 if v2_enabled else 0,
		"scheduler_enabled": scheduler_enabled,
		"blockers": blockers,
		"warnings": warnings,
		"unmapped_pos_users": unmapped_users,
		"unmapped_pos_warehouses": unmapped_warehouses,
		"checks": role_checks,
	}

