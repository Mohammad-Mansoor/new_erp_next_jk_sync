"""Bounded data retention and payload pruning lifecycle for JK Sync V2."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta
from typing import Any

import frappe
from frappe.utils import cint, now_datetime

from jk_sync.db.tx import strict_sync_transaction
from jk_sync.sync.runtime_locks import acquire_runtime_lease, release_runtime_lease

DEFAULT_STATUS_CHANGE_RETENTION_DAYS = 30
DEFAULT_INBOX_PAYLOAD_RETENTION_DAYS = 45
DEFAULT_OUTBOX_PAYLOAD_RETENTION_DAYS = 45
DEFAULT_RETENTION_BATCH_SIZE = 500
DEFAULT_MAX_BATCHES_PER_PASS = 20
MIN_RETENTION_DAYS = 1

STATUS_CHANGE_TABLE = "`jk_sync_status_change`"
BRANCH_CURSOR_TABLE = "`jk_sync_branch_cursor`"
INBOX_TABLE = "`tabBranch Sync Inbox`"
OUTBOX_TABLE = "`tabBranch Sync Outbox`"


def _coerce_dt(value: datetime | str | None) -> datetime:
	if isinstance(value, datetime):
		return value.replace(microsecond=0)
	if isinstance(value, str) and value.strip():
		return datetime.fromisoformat(value.strip().replace(" ", "T")).replace(microsecond=0)
	val = now_datetime()
	return val.replace(microsecond=0) if isinstance(val, datetime) else datetime.utcnow().replace(microsecond=0)


def _resolve_retention_days(override_days: int | None, config_field: str, default_days: int) -> int:
	if override_days is not None:
		return max(MIN_RETENTION_DAYS, int(override_days))
	cfg = frappe.db.get_singles_dict("Branch Sync Config") or {}
	raw = cfg.get(config_field)
	parsed = cint(raw) if raw not in (None, "") else default_days
	return max(MIN_RETENTION_DAYS, parsed if parsed > 0 else default_days)


def prune_status_change_history(
	*,
	retention_days: int | None = None,
	batch_size: int = DEFAULT_RETENTION_BATCH_SIZE,
	max_batches: int = DEFAULT_MAX_BATCHES_PER_PASS,
	now_dt: datetime | None = None,
) -> dict[str, Any]:
	"""Prune old `jk_sync_status_change` rows per branch and advance `min_retained_seq` atomically.

	Deletes only a contiguous old prefix `[1 .. N]` per branch (`changed_at < cutoff`) inside a
	strict transaction while locking `jk_sync_branch_cursor` first (matching append lock order)
	and setting `min_retained_seq = GREATEST(min_retained_seq, N)`. Any branch whose
	`after_cursor < min_retained_seq` will deterministically detect a cursor gap and trigger
	reconciliation.
	"""
	now = _coerce_dt(now_dt)
	days = _resolve_retention_days(
		retention_days, "status_change_retention_days", DEFAULT_STATUS_CHANGE_RETENTION_DAYS
	)
	cutoff = now - timedelta(days=days)
	clamped_batch = max(1, min(5000, int(batch_size)))
	clamped_max_batches = max(1, int(max_batches))

	total_deleted = 0
	batches_run = 0
	branches_pruned: dict[str, dict[str, int]] = {}

	branch_rows = frappe.db.sql(
		f"""
		SELECT DISTINCT `branch_id`
		FROM {STATUS_CHANGE_TABLE} USE INDEX (idx_status_changed_at)
		WHERE `changed_at` < %s
		ORDER BY `branch_id` ASC
		""",
		(cutoff,),
	)
	candidate_branches = [str(r[0]) for r in branch_rows if r and r[0]]

	for branch_id in candidate_branches:
		if batches_run >= clamped_max_batches:
			break

		while batches_run < clamped_max_batches:
			batches_run += 1
			deleted_in_batch = 0
			new_min_retained = 0

			with strict_sync_transaction():
				# Lock order matches append_status_changes_in_tx(): cursor row first, then status_change
				cursor_rows = frappe.db.sql(
					f"""
					SELECT `last_seq`, `min_retained_seq`
					FROM {BRANCH_CURSOR_TABLE}
					WHERE `branch_id` = %s
					FOR UPDATE
					""",
					(branch_id,),
					as_dict=True,
				)
				if not cursor_rows:
					break

				current_min_retained = int(cursor_rows[0].get("min_retained_seq") or 0)
				keep_floor_rows = frappe.db.sql(
					f"""
					SELECT MIN(`cursor_seq`)
					FROM {STATUS_CHANGE_TABLE}
					WHERE `branch_id` = %s
					  AND `changed_at` >= %s
					""",
					(branch_id, cutoff),
				)
				first_retained_seq = (
					int(keep_floor_rows[0][0])
					if keep_floor_rows and keep_floor_rows[0] and keep_floor_rows[0][0] is not None
					else None
				)

				if first_retained_seq is not None:
					seq_rows = frappe.db.sql(
						f"""
						SELECT `cursor_seq`
						FROM {STATUS_CHANGE_TABLE}
						WHERE `branch_id` = %s
						  AND `cursor_seq` < %s
						  AND `changed_at` < %s
						ORDER BY `cursor_seq` ASC
						LIMIT %s
						""",
						(branch_id, first_retained_seq, cutoff, clamped_batch),
					)
				else:
					seq_rows = frappe.db.sql(
						f"""
						SELECT `cursor_seq`
						FROM {STATUS_CHANGE_TABLE}
						WHERE `branch_id` = %s
						  AND `changed_at` < %s
						ORDER BY `cursor_seq` ASC
						LIMIT %s
						""",
						(branch_id, cutoff, clamped_batch),
					)

				seqs = [int(r[0]) for r in seq_rows if r and r[0] is not None]
				if not seqs:
					break

				max_seq = seqs[-1]
				new_min_retained = max(current_min_retained, max_seq)
				frappe.db.sql(
					f"""
					DELETE FROM {STATUS_CHANGE_TABLE}
					WHERE `branch_id` = %s
					  AND `cursor_seq` <= %s
					  AND `changed_at` < %s
					""",
					(branch_id, max_seq, cutoff),
				)
				deleted_in_batch = len(seqs)
				frappe.db.sql(
					f"""
					UPDATE {BRANCH_CURSOR_TABLE}
					SET `min_retained_seq` = GREATEST(`min_retained_seq`, %s),
					    `updated_at` = %s
					WHERE `branch_id` = %s
					""",
					(new_min_retained, now, branch_id),
				)

			total_deleted += deleted_in_batch
			meta = branches_pruned.setdefault(
				branch_id, {"deleted": 0, "min_retained_seq": new_min_retained}
			)
			meta["deleted"] += deleted_in_batch
			meta["min_retained_seq"] = max(meta["min_retained_seq"], new_min_retained)

			if deleted_in_batch < clamped_batch:
				break

	return {
		"retention_days": days,
		"cutoff": cutoff.isoformat(sep=" "),
		"deleted": total_deleted,
		"batches": batches_run,
		"branches": branches_pruned,
	}


def prune_inbox_payloads(
	*,
	retention_days: int | None = None,
	batch_size: int = DEFAULT_RETENTION_BATCH_SIZE,
	max_batches: int = DEFAULT_MAX_BATCHES_PER_PASS,
	now_dt: datetime | None = None,
) -> dict[str, Any]:
	"""Clear `payload` and mark `payload_pruned_at` on old terminal `PROCESSED` Inbox rows.

	Uses `idx_inbox_retain (status, processed_at, payload_pruned_at)` and preserves the Inbox
	row itself (metadata, remote_docname, error_history, audit fields) forever.
	"""
	now = _coerce_dt(now_dt)
	days = _resolve_retention_days(
		retention_days, "inbox_payload_retention_days", DEFAULT_INBOX_PAYLOAD_RETENTION_DAYS
	)
	cutoff = now - timedelta(days=days)
	clamped_batch = max(1, min(5000, int(batch_size)))
	clamped_max_batches = max(1, int(max_batches))

	total_pruned = 0
	batches_run = 0

	for _ in range(clamped_max_batches):
		batches_run += 1
		pruned_in_batch = 0

		with strict_sync_transaction():
			rows = frappe.db.sql(
				f"""
				SELECT `name`
				FROM {INBOX_TABLE} USE INDEX (idx_inbox_retain)
				WHERE `status` = 'PROCESSED'
				  AND `processed_at` IS NOT NULL
				  AND `processed_at` < %s
				  AND `payload_pruned_at` IS NULL
				ORDER BY `processed_at` ASC, `name` ASC
				LIMIT %s
				""",
				(cutoff, clamped_batch),
			)
			names = [str(r[0]) for r in rows if r and r[0]]
			if not names:
				break

			frappe.db.sql(
				f"""
				UPDATE {INBOX_TABLE} USE INDEX (PRIMARY)
				SET `payload` = NULL,
				    `payload_pruned_at` = %s
				WHERE `name` IN %s
				  AND `status` = 'PROCESSED'
				  AND `payload_pruned_at` IS NULL
				""",
				(now, tuple(names)),
			)
			pruned_in_batch = len(names)

		total_pruned += pruned_in_batch
		if pruned_in_batch < clamped_batch:
			break

	return {
		"retention_days": days,
		"cutoff": cutoff.isoformat(sep=" "),
		"pruned": total_pruned,
		"batches": batches_run,
	}


def prune_outbox_payloads(
	*,
	retention_days: int | None = None,
	batch_size: int = DEFAULT_RETENTION_BATCH_SIZE,
	max_batches: int = DEFAULT_MAX_BATCHES_PER_PASS,
	now_dt: datetime | None = None,
) -> dict[str, Any]:
	"""Clear heavy `payload` JSON on old terminal `PROCESSED`/`SUCCESS` Outbox rows.

	Uses `idx_outbox_retain (status, completed_at)` while preserving Outbox ledger rows,
	sequence IDs, cloud status metadata, and error histories intact.
	"""
	now = _coerce_dt(now_dt)
	days = _resolve_retention_days(
		retention_days, "inbox_payload_retention_days", DEFAULT_OUTBOX_PAYLOAD_RETENTION_DAYS
	)
	cutoff = now - timedelta(days=days)
	clamped_batch = max(1, min(5000, int(batch_size)))
	clamped_max_batches = max(1, int(max_batches))

	total_pruned = 0
	batches_run = 0

	for _ in range(clamped_max_batches):
		batches_run += 1
		pruned_in_batch = 0

		with strict_sync_transaction():
			rows = frappe.db.sql(
				f"""
				SELECT `name`
				FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_retain)
				WHERE `status` IN ('PROCESSED', 'SUCCESS')
				  AND `completed_at` IS NOT NULL
				  AND `completed_at` < %s
				  AND `payload` IS NOT NULL
				ORDER BY `completed_at` ASC, `name` ASC
				LIMIT %s
				""",
				(cutoff, clamped_batch),
			)
			names = [str(r[0]) for r in rows if r and r[0]]
			if not names:
				break

			frappe.db.sql(
				f"""
				UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
				SET `payload` = NULL
				WHERE `name` IN %s
				  AND `status` IN ('PROCESSED', 'SUCCESS')
				  AND `payload` IS NOT NULL
				""",
				(tuple(names),),
			)
			pruned_in_batch = len(names)

		total_pruned += pruned_in_batch
		if pruned_in_batch < clamped_batch:
			break

	return {
		"retention_days": days,
		"cutoff": cutoff.isoformat(sep=" "),
		"pruned": total_pruned,
		"batches": batches_run,
	}


def prune_metrics_buckets(
	*,
	retention_days: int | None = None,
	batch_size: int = DEFAULT_RETENTION_BATCH_SIZE,
	max_batches: int = DEFAULT_MAX_BATCHES_PER_PASS,
	now_dt: datetime | None = None,
) -> dict[str, Any]:
	"""Prune historical jk_sync_metrics_bucket rollups older than retention_days."""
	if not frappe.db.sql(
		"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'jk_sync_metrics_bucket'"
	):
		return {"retention_days": 90, "pruned": 0, "batches": 0}

	now = _coerce_dt(now_dt)
	days = _resolve_retention_days(retention_days, "metrics_retention_days", 90)
	cutoff = now - timedelta(days=days)
	clamped_batch = max(1, min(5000, int(batch_size)))
	clamped_max_batches = max(1, int(max_batches))

	total_pruned = 0
	batches_run = 0
	while batches_run < clamped_max_batches:
		batches_run += 1
		with strict_sync_transaction():
			frappe.db.sql(
				f"""
				DELETE FROM `jk_sync_metrics_bucket`
				WHERE `bucket_start` < %s
				ORDER BY `bucket_start` ASC
				LIMIT {clamped_batch}
				""",
				(cutoff,),
			)
			cur = getattr(frappe.db, "_cursor", None)
			deleted = int(cur.rowcount) if cur is not None and cur.rowcount is not None else 0
		total_pruned += deleted
		if deleted < clamped_batch:
			break

	return {
		"retention_days": days,
		"cutoff": cutoff.isoformat(sep=" "),
		"pruned": total_pruned,
		"batches": batches_run,
	}


def prune_master_sync_logs(
	*,
	retention_days: int | None = None,
	batch_size: int = DEFAULT_RETENTION_BATCH_SIZE,
	max_batches: int = DEFAULT_MAX_BATCHES_PER_PASS,
	now_dt: datetime | None = None,
) -> dict[str, Any]:
	"""Prune historical jk_sync_master_apply_log and jk_sync_master_poll_log rows older than retention_days."""
	now = _coerce_dt(now_dt)
	days = _resolve_retention_days(retention_days, "metrics_retention_days", 90)
	cutoff = now - timedelta(days=days)
	clamped_batch = max(1, min(5000, int(batch_size)))
	clamped_max_batches = max(1, int(max_batches))
	deleted_counts = {"apply_log": 0, "poll_log": 0}

	for tbl, col, key in (
		("jk_sync_master_apply_log", "synced_at", "apply_log"),
		("jk_sync_master_poll_log", "polled_at", "poll_log"),
	):
		try:
			if not frappe.db.sql(
				"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
				(tbl,),
			):
				continue
		except Exception:
			continue

		batches_run = 0
		while batches_run < clamped_max_batches:
			batches_run += 1
			with strict_sync_transaction():
				frappe.db.sql(
					f"DELETE FROM `{tbl}` WHERE `{col}` < %s ORDER BY `id` ASC LIMIT {clamped_batch}",
					(cutoff,),
				)
				cur = getattr(frappe.db, "_cursor", None)
				deleted = int(cur.rowcount) if cur is not None and cur.rowcount is not None else 0
			deleted_counts[key] += deleted
			if deleted < clamped_batch:
				break

	return {"retention_days": days, "cutoff": cutoff.isoformat(sep=" "), **deleted_counts}


def run_retention_cleanup(
	*,
	batch_size: int = DEFAULT_RETENTION_BATCH_SIZE,
	max_batches: int = DEFAULT_MAX_BATCHES_PER_PASS,
	now_dt: datetime | None = None,
) -> dict[str, Any]:
	"""Run role-appropriate retention pruning (`Cloud`: Inbox + Status Feed; `Branch`: Outbox) and metrics rollup cleanup."""
	cfg = frappe.db.get_singles_dict("Branch Sync Config") or {}
	is_cloud = cint(cfg.get("is_cloud") or 0) == 1
	now = _coerce_dt(now_dt)

	result: dict[str, Any] = {
		"role": "cloud" if is_cloud else "branch",
		"checked_at": now.isoformat(sep=" "),
		"status_change": None,
		"inbox_payloads": None,
		"outbox_payloads": None,
		"metrics_buckets": prune_metrics_buckets(
			batch_size=batch_size, max_batches=max_batches, now_dt=now
		),
		"master_sync_logs": prune_master_sync_logs(
			batch_size=batch_size, max_batches=max_batches, now_dt=now
		),
	}
	if is_cloud:
		result["status_change"] = prune_status_change_history(
			batch_size=batch_size, max_batches=max_batches, now_dt=now
		)
		result["inbox_payloads"] = prune_inbox_payloads(
			batch_size=batch_size, max_batches=max_batches, now_dt=now
		)
	else:
		result["outbox_payloads"] = prune_outbox_payloads(
			batch_size=batch_size, max_batches=max_batches, now_dt=now
		)
	return result


def scheduled_retention_cleanup() -> dict[str, Any]:
	"""Hourly cron job wrapper guarded by `sync_v2_enabled` and `sync_retention_job` lease."""
	cfg = frappe.db.get_singles_dict("Branch Sync Config") or {}
	if cint(cfg.get("sync_v2_enabled") or 0) != 1:
		return {"skipped": True, "reason": "SYNC_V2_DISABLED"}

	owner_id = f"ret-{frappe.generate_hash(length=8)}"
	tok = str(uuid.uuid4())
	lease = acquire_runtime_lease("sync_retention_job", owner_id, tok, lease_seconds=300)
	if not lease.get("acquired"):
		return {"skipped": True, "reason": "RETENTION_LOCK_HELD"}

	fv = int(lease["fence_version"])
	try:
		return run_retention_cleanup()
	finally:
		release_runtime_lease("sync_retention_job", owner_id, tok, fv)
