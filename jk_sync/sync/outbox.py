from __future__ import annotations

import gzip
import hashlib
import hmac
import json
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import frappe
import requests
from frappe.utils import cint, now_datetime

from jk_sync.db.queries import allocate_local_outbox_seq_id
from jk_sync.db.tx import (
	FencingLostError,
	SyncTimeoutProfile,
	execute_fenced_update,
	strict_sync_transaction,
)
from jk_sync.sync.runtime_locks import (
	acquire_runtime_lease,
	append_error_history,
	is_runtime_lease_active,
	record_runtime_marker,
	redact_sensitive_text,
	release_runtime_lease,
	renew_runtime_lease,
)
from jk_sync.sync.stage1 import (
	EVENT_TYPE_TO_DEFAULT_DOCTYPE,
	MAX_BATCH_PAYLOAD_BYTES,
	MAX_BATCH_SIZE,
)

OUTBOX_TABLE = "`tabBranch Sync Outbox`"

DEFAULT_BATCH_SIZE = 100
MIN_BATCH_SIZE = 1
MAX_OUTBOX_BATCH_SIZE = MAX_BATCH_SIZE  # 250 — hard ceiling from Stage 1
DEFAULT_OUTBOX_PAYLOAD_BYTES = 12 * 1024 * 1024  # Safely below Stage 1's 16 MiB cap
DEFAULT_OUTBOX_LEASE_SECONDS = 180
DEFAULT_SCHEDULER_LEASE_SECONDS = 90
DEFAULT_CONNECT_TIMEOUT_SECONDS = 5.0
DEFAULT_READ_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_EVENTS_PER_PASS = 1000
DEFAULT_MAX_BATCHES_PER_PASS = 20
DEFAULT_MAX_DURATION_SECONDS = 45.0
DEFAULT_RECOVERY_SCAN_LIMIT = 200
DEFAULT_RECOVERY_MAX_ROUNDS = 10
DEFAULT_MAX_DISCOVERY_ROUNDS = 20
DEFAULT_LEGACY_STALE_GRACE_SECONDS = 300

SCHEDULER_LOCK_NAME = "outbox_v2_scheduler"
V1_ACTIVE_LOCK_NAME = "outbox_v1_active"
MARKER_OUTBOX_LAST_SUCCESS = "telemetry:outbox_last_success"
MARKER_CLOUD_LAST_COMM = "telemetry:cloud_last_comm"

CLAIMABLE_OUTBOX_STATUSES = ("PENDING", "RETRY_SEND", "RETRYABLE_FAILED")

PERMANENT_STAGE1_ERROR_CODES = frozenset(
	{
		"INVALID_EVENT_FORMAT",
		"INVALID_EVENT_ID",
		"MISSING_BRANCH_ID",
		"BRANCH_ID_MISMATCH",
		"BRANCH_DISABLED",
		"INVALID_BRANCH_SEQ_ID",
		"UNSUPPORTED_EVENT_TYPE",
		"INVALID_OWNER",
		"UNAUTHORIZED_USER",
		"USER_DISABLED",
		"INVALID_PAYLOAD",
		"INVALID_DEPENDENCY",
		"EVENT_ID_CONFLICT",
		"DUPLICATE_BRANCH_SEQ_ID",
		"DUPLICATE_CONFLICT",
	}
)

OUTBOX_TIMEOUTS = SyncTimeoutProfile(
	name="OUTBOX_V2",
	max_statement_time=30,
	idle_tx_timeout=60,
	rq_job_timeout=120,
	lease_ttl=DEFAULT_OUTBOX_LEASE_SECONDS,
)


@dataclass(frozen=True)
class OutboxRetryPolicy:
	"""Retry and bounded exponential backoff policy for Local Outbox V2."""

	base_delay_seconds: int = 5
	max_delay_seconds: int = 900
	jitter_ratio: float = 0.2
	max_transient_retries: int | None = None

	def compute_next_retry_delay(self, retry_count: int, *, deterministic: bool = False) -> int:
		exponent = max(0, int(retry_count) - 1)
		raw_delay = min(self.max_delay_seconds, self.base_delay_seconds * (2 ** min(exponent, 12)))
		if deterministic or self.jitter_ratio <= 0:
			return max(1, int(raw_delay))
		jitter_span = raw_delay * float(self.jitter_ratio)
		jittered = raw_delay + random.uniform(-jitter_span, jitter_span)
		return max(1, min(int(self.max_delay_seconds), int(round(jittered))))

	def should_mark_permanent_on_transient(self, next_retry_count: int) -> bool:
		if self.max_transient_retries is None:
			return False
		return int(next_retry_count) >= int(self.max_transient_retries)


DEFAULT_RETRY_POLICY = OutboxRetryPolicy()

# Backward-compatible local alias for tests/diagnostics importing _redact_text from outbox
_redact_text = redact_sensitive_text


def _coerce_datetime(value: Any) -> datetime:
	if isinstance(value, datetime):
		return value
	if isinstance(value, str) and value:
		return datetime.fromisoformat(value.replace(" ", "T"))
	return now_datetime()


def _now_db_datetime() -> datetime:
	val = now_datetime()
	if isinstance(val, datetime):
		return val.replace(microsecond=0)
	return _coerce_datetime(val).replace(microsecond=0)


def _clamp_batch_size(requested: int | None) -> int:
	if requested is None:
		return DEFAULT_BATCH_SIZE
	return max(MIN_BATCH_SIZE, min(MAX_OUTBOX_BATCH_SIZE, int(requested)))


def get_sync_config_snapshot() -> dict[str, Any]:
	"""Read current Branch Sync Config values without logging credentials."""
	from jk_sync.sync.status_feed import get_local_status_cursor

	config = frappe.get_single("Branch Sync Config")
	api_secret = None
	try:
		api_secret = config.get_password("api_secret", raise_exception=False)
	except TypeError:
		try:
			api_secret = config.get_password("api_secret")
		except Exception:
			api_secret = None
	except Exception:
		api_secret = None

	return {
		"branch_id": (config.branch_id or "").strip(),
		"cloud_url": (config.cloud_url or "").strip(),
		"api_key": (config.api_key or "").strip(),
		"api_secret": api_secret or "",
		"is_cloud": cint(getattr(config, "is_cloud", 0)),
		"sync_v2_enabled": cint(getattr(config, "sync_v2_enabled", 0)),
		"batch_size": _clamp_batch_size(getattr(config, "batch_size", None) or DEFAULT_BATCH_SIZE),
		"last_status_cursor": get_local_status_cursor(),
	}


def _get_local_branch_id_cached() -> str:
	rows = frappe.db.sql(
		"SELECT value FROM `tabSingles` WHERE doctype = 'Branch Sync Config' AND field = 'branch_id' LIMIT 1"
	)
	return str(rows[0][0] or "").strip() if rows and rows[0] else ""


def is_outbox_v2_enabled(config: dict[str, Any] | None = None) -> bool:
	"""Return True only on branch servers when sync_v2_enabled=1 and is_cloud=0."""
	if config is None:
		rows = frappe.db.sql(
			"SELECT field, value FROM `tabSingles` "
			"WHERE doctype = 'Branch Sync Config' AND field IN ('is_cloud', 'sync_v2_enabled')"
		)
		values = {field: val for field, val in rows} if rows else {}
		is_cloud = cint(values.get("is_cloud", 0))
		sync_v2_enabled = cint(values.get("sync_v2_enabled", 0))
		return sync_v2_enabled == 1 and is_cloud == 0
	return cint(config.get("sync_v2_enabled", 0)) == 1 and cint(config.get("is_cloud", 0)) == 0


def _extract_v2_doc_metadata(event_type: str, payload_dict: Any) -> dict[str, Any]:
	doc = payload_dict.get("doc") if isinstance(payload_dict, dict) else None
	if not isinstance(doc, dict):
		return {
			"source_doctype": EVENT_TYPE_TO_DEFAULT_DOCTYPE.get(event_type),
			"source_docname": None,
			"business_key": None,
			"pos_opening_entry": None,
			"merge_log_posting_date": None,
			"merge_log_posting_time": None,
		}

	source_doctype = doc.get("doctype") or EVENT_TYPE_TO_DEFAULT_DOCTYPE.get(event_type)
	source_docname = doc.get("name")
	business_key = (
		f"{source_doctype}::{source_docname}"[:285]
		if source_doctype and source_docname
		else None
	)
	pos_opening_entry = doc.get("custom_pos_opening_entry") or doc.get("pos_opening_entry")
	merge_date = doc.get("posting_date") if event_type == "POS Closing" else None
	merge_time = doc.get("posting_time") if event_type == "POS Closing" else None

	return {
		"source_doctype": source_doctype,
		"source_docname": source_docname,
		"business_key": business_key,
		"pos_opening_entry": pos_opening_entry,
		"merge_log_posting_date": merge_date,
		"merge_log_posting_time": merge_time,
	}


def enqueue_event(
	event_type: str,
	payload_dict: Any,
	depends_on: Any = None,
	*,
	use_v2: bool | None = None,
	event_id: str | None = None,
	depends_on_json: Any = None,
	branch_id: str | None = None,
) -> str:
	"""Enqueue a local outbox event.

	Preserves legacy single-event behavior (`seq_id = NULL`, legacy `depends_on`) unless
	`use_v2=True` or `Branch Sync Config` has `sync_v2_enabled=1` and `is_cloud=0`.
	"""
	v2_active = bool(use_v2) if use_v2 is not None else is_outbox_v2_enabled()
	resolved_event_id = event_id or frappe.generate_hash(length=20)
	resolved_branch_id = (branch_id if branch_id is not None else _get_local_branch_id_cached()).strip()
	if v2_active and not resolved_branch_id:
		frappe.throw(
			"Branch Sync Config.branch_id is required to enqueue Outbox V2 events.",
			title="Missing Branch ID",
		)

	doc_args: dict[str, Any] = {
		"doctype": "Branch Sync Outbox",
		"event_id": resolved_event_id,
		"event_type": event_type,
		"payload": frappe.as_json(payload_dict),
	}
	if resolved_branch_id:
		doc_args["branch_id"] = resolved_branch_id

	if v2_active:
		seq_id = allocate_local_outbox_seq_id()
		meta = _extract_v2_doc_metadata(event_type, payload_dict)
		doc_args.update(
			{
				"seq_id": int(seq_id),
				"source_doctype": meta["source_doctype"],
				"source_docname": meta["source_docname"],
				"business_key": meta["business_key"],
				"pos_opening_entry": meta["pos_opening_entry"],
				"merge_log_posting_date": meta["merge_log_posting_date"],
				"merge_log_posting_time": meta["merge_log_posting_time"],
				"migrated_v2": 1,
				"fence_version": 0,
			}
		)
		if depends_on_json is not None:
			doc_args["depends_on_json"] = (
				depends_on_json if isinstance(depends_on_json, str) else json.dumps(depends_on_json)
			)
		elif isinstance(depends_on, list) and depends_on and isinstance(depends_on[0], dict):
			doc_args["depends_on_json"] = json.dumps(depends_on)
		elif depends_on:
			doc_args["depends_on"] = (
				depends_on if isinstance(depends_on, str) else json.dumps(depends_on)
			)
	else:
		if depends_on:
			doc_args["depends_on"] = (
				depends_on if isinstance(depends_on, str) else json.dumps(depends_on)
			)
		if depends_on_json is not None:
			doc_args["depends_on_json"] = (
				depends_on_json if isinstance(depends_on_json, str) else json.dumps(depends_on_json)
			)

	outbox_doc = frappe.get_doc(doc_args)
	outbox_doc.insert(ignore_permissions=True)
	return resolved_event_id


def enqueue_outbox_event_v2(
	event_type: str,
	payload_dict: Any,
	depends_on_json: Any = None,
	event_id: str | None = None,
	branch_id: str | None = None,
) -> dict[str, Any]:
	"""Explicitly enqueue a Sync V2 outbox event with monotonic local `seq_id`."""
	assigned_id = enqueue_event(
		event_type,
		payload_dict,
		depends_on=None,
		use_v2=True,
		event_id=event_id,
		depends_on_json=depends_on_json,
		branch_id=branch_id,
	)
	seq_id = frappe.db.get_value("Branch Sync Outbox", assigned_id, "seq_id")
	return {"event_id": assigned_id, "seq_id": int(seq_id) if seq_id is not None else None}


def compute_outbox_signature(
	branch_id: str,
	timestamp_str: str,
	raw_body: bytes,
	api_secret: str,
) -> str:
	"""Compute Stage 1 batch HMAC-SHA256 hex digest over branch_id + timestamp + raw_body."""
	canonical = f"{branch_id}{timestamp_str}".encode("utf-8") + raw_body
	return hmac.new(api_secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()


def _discover_outbox_candidates_nonlocking(
	now_dt: datetime,
	*,
	limit: int,
	seen_names: set[str],
	cursors: dict[tuple[str, str], Any],
) -> list[dict[str, Any]]:
	"""Non-locking covering scan across idx_outbox_send.

	Starts from the earliest eligible rows on each new claim call so non-transactional MariaDB
	SEQUENCE rows committed slowly/out-of-order are never skipped. Keyset cursors advance
	strictly within a single multi-round claim call only to skip rows locked by sibling workers.
	"""
	per_slice_limit = max(int(limit), 50)
	candidates: dict[str, dict[str, Any]] = {}

	for status in CLAIMABLE_OUTBOX_STATUSES:
		# Slice 1: next_retry_at IS NULL AND seq_id IS NOT NULL
		key_null_seq = (status, "null_retry_with_seq")
		cur_null_seq = cursors.get(key_null_seq)
		if cur_null_seq is None:
			rows = frappe.db.sql(
				f"""
				SELECT name, status, seq_id, next_retry_at, retry_count
				FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_send)
				WHERE status = %s
				  AND next_retry_at IS NULL
				  AND seq_id IS NOT NULL
				ORDER BY seq_id ASC, name ASC
				LIMIT %s
				""",
				(status, per_slice_limit),
				as_dict=True,
			)
		else:
			c_seq, c_name = cur_null_seq
			rows = frappe.db.sql(
				f"""
				SELECT name, status, seq_id, next_retry_at, retry_count
				FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_send)
				WHERE status = %s
				  AND next_retry_at IS NULL
				  AND seq_id IS NOT NULL
				  AND (seq_id > %s OR (seq_id = %s AND name > %s))
				ORDER BY seq_id ASC, name ASC
				LIMIT %s
				""",
				(status, c_seq, c_seq, c_name, per_slice_limit),
				as_dict=True,
			)
		if rows:
			last = rows[-1]
			cursors[key_null_seq] = (int(last["seq_id"]), last["name"])
			for r in rows:
				if r["name"] not in seen_names:
					candidates[r["name"]] = r

		# Slice 2: next_retry_at IS NOT NULL AND next_retry_at <= now_dt
		key_due_retry = (status, "due_retry")
		cur_due_retry = cursors.get(key_due_retry)
		if cur_due_retry is None:
			rows = frappe.db.sql(
				f"""
				SELECT name, status, seq_id, next_retry_at, retry_count
				FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_send)
				WHERE status = %s
				  AND next_retry_at IS NOT NULL
				  AND next_retry_at <= %s
				ORDER BY next_retry_at ASC, seq_id ASC, name ASC
				LIMIT %s
				""",
				(status, now_dt, per_slice_limit),
				as_dict=True,
			)
		else:
			c_retry, c_seq, c_name = cur_due_retry
			if c_seq is None:
				rows = frappe.db.sql(
					f"""
					SELECT name, status, seq_id, next_retry_at, retry_count
					FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_send)
					WHERE status = %s
					  AND next_retry_at IS NOT NULL
					  AND next_retry_at <= %s
					  AND (
						next_retry_at > %s
						OR (next_retry_at = %s AND seq_id IS NOT NULL)
						OR (next_retry_at = %s AND seq_id IS NULL AND name > %s)
					  )
					ORDER BY next_retry_at ASC, seq_id ASC, name ASC
					LIMIT %s
					""",
					(status, now_dt, c_retry, c_retry, c_retry, c_name, per_slice_limit),
					as_dict=True,
				)
			else:
				rows = frappe.db.sql(
					f"""
					SELECT name, status, seq_id, next_retry_at, retry_count
					FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_send)
					WHERE status = %s
					  AND next_retry_at IS NOT NULL
					  AND next_retry_at <= %s
					  AND (
						next_retry_at > %s
						OR (next_retry_at = %s AND seq_id > %s)
						OR (next_retry_at = %s AND seq_id = %s AND name > %s)
					  )
					ORDER BY next_retry_at ASC, seq_id ASC, name ASC
					LIMIT %s
					""",
					(status, now_dt, c_retry, c_retry, c_seq, c_retry, c_seq, c_name, per_slice_limit),
					as_dict=True,
				)
		if rows:
			last = rows[-1]
			cursors[key_due_retry] = (last["next_retry_at"], last["seq_id"], last["name"])
			for r in rows:
				if r["name"] not in seen_names:
					candidates[r["name"]] = r

		# Slice 3: legacy unsequenced rows (next_retry_at IS NULL AND seq_id IS NULL)
		key_legacy = (status, "legacy_null_seq")
		cur_legacy = cursors.get(key_legacy)
		if cur_legacy is None:
			rows = frappe.db.sql(
				f"""
				SELECT name, status, seq_id, next_retry_at, retry_count
				FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_send)
				WHERE status = %s
				  AND next_retry_at IS NULL
				  AND seq_id IS NULL
				ORDER BY name ASC
				LIMIT %s
				""",
				(status, per_slice_limit),
				as_dict=True,
			)
		else:
			rows = frappe.db.sql(
				f"""
				SELECT name, status, seq_id, next_retry_at, retry_count
				FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_send)
				WHERE status = %s
				  AND next_retry_at IS NULL
				  AND seq_id IS NULL
				  AND name > %s
				ORDER BY name ASC
				LIMIT %s
				""",
				(status, cur_legacy, per_slice_limit),
				as_dict=True,
			)
		if rows:
			cursors[key_legacy] = rows[-1]["name"]
			for r in rows:
				if r["name"] not in seen_names:
					candidates[r["name"]] = r

	ordered = sorted(
		candidates.values(),
		key=lambda r: (
			0 if r["seq_id"] is not None else 1,
			int(r["seq_id"] or 0),
			r["name"],
		),
	)
	return ordered[:limit]


def claim_next_outbox_batch_v2(
	worker_id: str,
	claim_token: str | None = None,
	*,
	batch_size: int = DEFAULT_BATCH_SIZE,
	lease_seconds: int = DEFAULT_OUTBOX_LEASE_SECONDS,
	now_dt: datetime | None = None,
	max_discovery_rounds: int = DEFAULT_MAX_DISCOVERY_ROUNDS,
	branch_id: str | None = None,
) -> list[dict[str, Any]]:
	"""Claim up to `batch_size` due Outbox V2 events using exact PK SKIP LOCKED + fencing.

	Requests exactly `target_size` candidates per round to eliminate 2x over-locking between
	concurrent workers, advancing keyset cursors only past rows already locked in-flight.
	"""
	resolved_token = claim_token or str(uuid.uuid4())
	target_size = _clamp_batch_size(batch_size)
	lease_ttl = max(10, int(lease_seconds))
	default_branch = (branch_id if branch_id is not None else _get_local_branch_id_cached()) or ""
	seen_names: set[str] = set()
	cursors: dict[tuple[str, str], Any] = {}

	for _round in range(max(1, int(max_discovery_rounds))):
		ref_now = (now_dt or _now_db_datetime()).replace(microsecond=0)
		candidate_rows = _discover_outbox_candidates_nonlocking(
			ref_now,
			limit=target_size,
			seen_names=seen_names,
			cursors=cursors,
		)
		if not candidate_rows:
			return []

		candidate_names = [row["name"] for row in candidate_rows]
		seen_names.update(candidate_names)
		locked_selected: list[dict[str, Any]] = []

		for _dl_attempt in range(3):
			locked_selected = []
			try:
				with strict_sync_transaction(timeout_profile=OUTBOX_TIMEOUTS):
					placeholders = ", ".join(["%s"] * len(candidate_names))
					locked_rows = frappe.db.sql(
						f"""
						SELECT name, event_id, seq_id, branch_id, event_type, owner, status,
						       source_doctype, source_docname, business_key, pos_opening_entry,
						       merge_log_posting_date, merge_log_posting_time,
						       payload, depends_on, depends_on_json,
						       fence_version, retry_count, next_retry_at, error_history
						FROM {OUTBOX_TABLE} USE INDEX (PRIMARY)
						WHERE name IN ({placeholders})
						ORDER BY name ASC
						FOR UPDATE SKIP LOCKED
						""",
						tuple(candidate_names),
						as_dict=True,
					)

					live_due: list[dict[str, Any]] = []
					for row in locked_rows:
						if row["status"] not in CLAIMABLE_OUTBOX_STATUSES:
							continue
						nra = row.get("next_retry_at")
						if nra is not None and _coerce_datetime(nra) > ref_now:
							continue
						live_due.append(row)

					if live_due:
						live_due.sort(
							key=lambda r: (
								0 if r["seq_id"] is not None else 1,
								int(r["seq_id"] or 0),
								r["name"],
							)
						)
						locked_selected = live_due[:target_size]
						lease_expires_at = ref_now + timedelta(seconds=lease_ttl)

						with_seq_groups: dict[tuple[str, int], list[dict[str, Any]]] = {}
						without_seq: list[dict[str, Any]] = []
						for row in sorted(locked_selected, key=lambda r: r["name"]):
							if row["seq_id"] is None:
								without_seq.append(row)
							else:
								key = (row["status"], int(row.get("fence_version") or 0))
								with_seq_groups.setdefault(key, []).append(row)

						for (expected_status, expected_fv), grp_rows in with_seq_groups.items():
							grp_rows_sorted = sorted(grp_rows, key=lambda r: r["name"])
							grp_names = [r["name"] for r in grp_rows_sorted]
							grp_ph = ", ".join(["%s"] * len(grp_names))
							execute_fenced_update(
								f"""
								UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
								SET status = 'SENDING',
								    locked_by = %s,
								    claim_token = %s,
								    locked_at = %s,
								    lease_expires_at = %s,
								    sent_at = %s,
								    last_attempt_at = %s,
								    fence_version = COALESCE(fence_version, 0) + 1,
								    migrated_v2 = 1
								WHERE name IN ({grp_ph})
								  AND status = %s
								  AND COALESCE(fence_version, 0) = %s
								""",
								(
									worker_id,
									resolved_token,
									ref_now,
									lease_expires_at,
									ref_now,
									ref_now,
									*grp_names,
									expected_status,
									expected_fv,
								),
								expected_rows=len(grp_names),
								context="claim_next_outbox_batch_v2",
							)
							for r in grp_rows_sorted:
								r["status"] = "SENDING"
								r["locked_by"] = worker_id
								r["claim_token"] = resolved_token
								r["locked_at"] = ref_now
								r["lease_expires_at"] = lease_expires_at
								r["sent_at"] = ref_now
								r["last_attempt_at"] = ref_now
								r["fence_version"] = expected_fv + 1
								r["migrated_v2"] = 1

						for row in without_seq:
							assigned_seq = int(allocate_local_outbox_seq_id())
							expected_fv = int(row.get("fence_version") or 0)
							execute_fenced_update(
								f"""
								UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
								SET seq_id = %s,
								    status = 'SENDING',
								    locked_by = %s,
								    claim_token = %s,
								    locked_at = %s,
								    lease_expires_at = %s,
								    sent_at = %s,
								    last_attempt_at = %s,
								    fence_version = COALESCE(fence_version, 0) + 1,
								    migrated_v2 = 1
								WHERE name = %s
								  AND seq_id IS NULL
								  AND status = %s
								  AND COALESCE(fence_version, 0) = %s
								""",
								(
									assigned_seq,
									worker_id,
									resolved_token,
									ref_now,
									lease_expires_at,
									ref_now,
									ref_now,
									row["name"],
									row["status"],
									expected_fv,
								),
								expected_rows=1,
								context=f"claim_next_outbox_batch_v2:{row['name']}",
							)
							row["seq_id"] = assigned_seq
							row["status"] = "SENDING"
							row["locked_by"] = worker_id
							row["claim_token"] = resolved_token
							row["locked_at"] = ref_now
							row["lease_expires_at"] = lease_expires_at
							row["sent_at"] = ref_now
							row["last_attempt_at"] = ref_now
							row["fence_version"] = expected_fv + 1
							row["migrated_v2"] = 1

						locked_selected.sort(key=lambda r: (int(r["seq_id"] or 0), r["name"]))
				break
			except frappe.QueryDeadlockError:
				if _dl_attempt >= 2:
					raise
				time.sleep(random.uniform(0.005, 0.025))

		if locked_selected:
			return locked_selected

	return []


def renew_outbox_batch_lease(
	claimed_rows: list[dict[str, Any]],
	worker_id: str,
	claim_token: str,
	*,
	lease_seconds: int = DEFAULT_OUTBOX_LEASE_SECONDS,
	now_dt: datetime | None = None,
) -> list[dict[str, Any]]:
	"""Renew active worker lease on a claimed batch; raises FencingLostError if stolen."""
	if not claimed_rows:
		return []

	lease_ttl = max(10, int(lease_seconds))
	ref_now = (now_dt or _now_db_datetime()).replace(microsecond=0)
	new_expiry = ref_now + timedelta(seconds=lease_ttl)

	ordered = sorted(claimed_rows, key=lambda r: r["name"])
	names = [r["name"] for r in ordered]
	placeholders = ", ".join(["%s"] * len(names))

	with strict_sync_transaction(timeout_profile=OUTBOX_TIMEOUTS):
		locked = frappe.db.sql(
			f"""
			SELECT name, status, locked_by, claim_token, lease_expires_at, fence_version
			FROM {OUTBOX_TABLE} USE INDEX (PRIMARY)
			WHERE name IN ({placeholders})
			ORDER BY name ASC
			FOR UPDATE SKIP LOCKED
			""",
			tuple(names),
			as_dict=True,
		)
		locked_by_name = {r["name"]: r for r in locked}
		for row in ordered:
			live = locked_by_name.get(row["name"])
			if not live:
				raise FencingLostError(
					expected_rows=len(ordered),
					actual_rows=len(locked_by_name),
					context=f"renew_outbox_batch_lease missing/locked row {row['name']}",
				)
			if (
				live["status"] != "SENDING"
				or live["locked_by"] != worker_id
				or live["claim_token"] != claim_token
				or int(live.get("fence_version") or 0) != int(row.get("fence_version") or 0)
				or live.get("lease_expires_at") is None
				or _coerce_datetime(live["lease_expires_at"]) <= ref_now
			):
				raise FencingLostError(
					expected_rows=1,
					actual_rows=0,
					context=f"renew_outbox_batch_lease stale lease on {row['name']}",
				)

		fv_groups: dict[int, list[dict[str, Any]]] = {}
		for row in ordered:
			fv_groups.setdefault(int(row.get("fence_version") or 0), []).append(row)

		for expected_fv, grp_rows in fv_groups.items():
			grp_names = [r["name"] for r in grp_rows]
			grp_ph = ", ".join(["%s"] * len(grp_names))
			execute_fenced_update(
				f"""
				UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
				SET locked_at = %s,
				    lease_expires_at = %s,
				    fence_version = COALESCE(fence_version, 0) + 1
				WHERE name IN ({grp_ph})
				  AND status = 'SENDING'
				  AND locked_by = %s
				  AND claim_token = %s
				  AND COALESCE(fence_version, 0) = %s
				  AND lease_expires_at > %s
				""",
				(
					ref_now,
					new_expiry,
					*grp_names,
					worker_id,
					claim_token,
					expected_fv,
					ref_now,
				),
				expected_rows=len(grp_names),
				context="renew_outbox_batch_lease",
			)
			for r in grp_rows:
				r["locked_at"] = ref_now
				r["lease_expires_at"] = new_expiry
				r["fence_version"] = expected_fv + 1

	return claimed_rows


def recover_expired_outbox_leases(
	*,
	scan_limit: int = DEFAULT_RECOVERY_SCAN_LIMIT,
	max_rounds: int = DEFAULT_RECOVERY_MAX_ROUNDS,
	retry_policy: OutboxRetryPolicy | None = None,
	now_dt: datetime | None = None,
) -> dict[str, int]:
	"""Recover expired `SENDING` outbox leases using non-locking discovery + PK SKIP LOCKED."""
	policy = retry_policy or DEFAULT_RETRY_POLICY
	limit = max(1, min(1000, int(scan_limit)))
	cursor: tuple[datetime, str] | None = None
	metrics = {"inspected": 0, "recovered": 0, "permanent_failed": 0, "skipped_locked": 0, "rounds": 0}

	for _round in range(max(1, int(max_rounds))):
		ref_now = (now_dt or _now_db_datetime()).replace(microsecond=0)
		metrics["rounds"] += 1

		if cursor is None:
			candidates = frappe.db.sql(
				f"""
				SELECT name, lease_expires_at
				FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_lease)
				WHERE status = 'SENDING'
				  AND lease_expires_at IS NOT NULL
				  AND lease_expires_at <= %s
				ORDER BY lease_expires_at ASC, name ASC
				LIMIT %s
				""",
				(ref_now, limit),
				as_dict=True,
			)
		else:
			c_exp, c_name = cursor
			candidates = frappe.db.sql(
				f"""
				SELECT name, lease_expires_at
				FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_lease)
				WHERE status = 'SENDING'
				  AND lease_expires_at IS NOT NULL
				  AND lease_expires_at <= %s
				  AND (lease_expires_at > %s OR (lease_expires_at = %s AND name > %s))
				ORDER BY lease_expires_at ASC, name ASC
				LIMIT %s
				""",
				(ref_now, c_exp, c_exp, c_name, limit),
				as_dict=True,
			)

		if not candidates:
			break

		last = candidates[-1]
		cursor = (_coerce_datetime(last["lease_expires_at"]), last["name"])
		cand_names = [r["name"] for r in candidates]
		metrics["inspected"] += len(cand_names)

		with strict_sync_transaction(timeout_profile=OUTBOX_TIMEOUTS):
			placeholders = ", ".join(["%s"] * len(cand_names))
			locked = frappe.db.sql(
				f"""
				SELECT name, status, locked_by, claim_token, lease_expires_at,
				       fence_version, retry_count, error_log, error_history
				FROM {OUTBOX_TABLE} USE INDEX (PRIMARY)
				WHERE name IN ({placeholders})
				ORDER BY name ASC
				FOR UPDATE SKIP LOCKED
				""",
				tuple(cand_names),
				as_dict=True,
			)
			metrics["skipped_locked"] += max(0, len(cand_names) - len(locked))

			for row in locked:
				if row["status"] != "SENDING":
					continue
				exp = row.get("lease_expires_at")
				if exp is None or _coerce_datetime(exp) > ref_now:
					continue

				next_retry_count = int(row.get("retry_count") or 0) + 1
				is_permanent = policy.should_mark_permanent_on_transient(next_retry_count)
				target_status = "PERMANENT_FAILED" if is_permanent else "RETRY_SEND"
				delay_sec = policy.compute_next_retry_delay(next_retry_count)
				next_retry_at = None if is_permanent else (ref_now + timedelta(seconds=delay_sec))
				err_msg = redact_sensitive_text(
					f"Outbox send lease expired at {exp} (prior owner={row.get('locked_by')}); "
					f"requeued with preserved seq_id (attempt {next_retry_count})."
				)
				err_summary = redact_sensitive_text(err_msg, max_len=350)
				new_history = append_error_history(
					row.get("error_history"),
					ts=ref_now,
					action="LEASE_RECOVERED",
					prev_status="SENDING",
					new_status=target_status,
					error_category="LEASE_EXPIRED",
					actor="recover_expired_outbox_leases",
					summary=err_summary,
				)
				expected_fv = int(row.get("fence_version") or 0)

				execute_fenced_update(
					f"""
					UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
					SET status = %s,
					    locked_by = NULL,
					    claim_token = NULL,
					    locked_at = NULL,
					    lease_expires_at = NULL,
					    retry_count = %s,
					    next_retry_at = %s,
					    fence_version = COALESCE(fence_version, 0) + 1,
					    error_category = 'LEASE_EXPIRED',
					    last_error_summary = %s,
					    error_history = %s,
					    error_log = %s
					WHERE name = %s
					  AND status = 'SENDING'
					  AND COALESCE(fence_version, 0) = %s
					  AND (locked_by = %s OR (locked_by IS NULL AND %s IS NULL))
					  AND (claim_token = %s OR (claim_token IS NULL AND %s IS NULL))
					""",
					(
						target_status,
						next_retry_count,
						next_retry_at,
						err_summary,
						new_history,
						err_msg,
						row["name"],
						expected_fv,
						row.get("locked_by"),
						row.get("locked_by"),
						row.get("claim_token"),
						row.get("claim_token"),
					),
					expected_rows=1,
					context=f"recover_expired_outbox_leases:{row['name']}",
				)
				metrics["recovered"] += 1
				if is_permanent:
					metrics["permanent_failed"] += 1

		if len(candidates) < limit:
			break

	return metrics


def recover_legacy_processing_outbox_rows(
	*,
	stale_grace_seconds: int = DEFAULT_LEGACY_STALE_GRACE_SECONDS,
	scan_limit: int = DEFAULT_RECOVERY_SCAN_LIMIT,
	max_rounds: int = 5,
	require_v2_enabled: bool = True,
	now_dt: datetime | None = None,
) -> dict[str, Any]:
	"""Safely transition abandoned legacy V1 `PROCESSING` rows into V2 `RETRY_SEND`.

	Safety guarantees:
	- Refuses to touch `PROCESSING` rows unless explicit cutover (`sync_v2_enabled=1, is_cloud=0`)
	  is active (when `require_v2_enabled=True`).
	- Checks `jk_sync_runtime_lock` (`outbox_v1_active`); if a V1 worker holds an unexpired
	  runtime lease, recovery defers cleanly so V1 and V2 can never run concurrently on one event.
	- Only transitions rows whose `locked_at` is older than `stale_grace_seconds` (or NULL) via
	  PK `FOR UPDATE SKIP LOCKED` + fenced `USE INDEX (PRIMARY)` update, preserving `event_id`
	  and payload and leaving lazy `seq_id` allocation to the next V2 claim.
	"""
	metrics: dict[str, Any] = {
		"deferred_v2_disabled": False,
		"deferred_active_v1": False,
		"inspected": 0,
		"recovered": 0,
		"skipped_locked": 0,
		"rounds": 0,
	}
	if require_v2_enabled and not is_outbox_v2_enabled():
		metrics["deferred_v2_disabled"] = True
		return metrics

	ref_now = (now_dt or _now_db_datetime()).replace(microsecond=0)
	if is_runtime_lease_active(V1_ACTIVE_LOCK_NAME, now_dt=ref_now):
		metrics["deferred_active_v1"] = True
		return metrics

	cutoff_dt = ref_now - timedelta(seconds=max(0, int(stale_grace_seconds)))
	limit = max(1, min(500, int(scan_limit)))
	last_name = ""

	for _round in range(max(1, int(max_rounds))):
		metrics["rounds"] += 1
		candidates = frappe.db.sql(
			f"""
			SELECT name
			FROM {OUTBOX_TABLE} USE INDEX (idx_outbox_send)
			WHERE status = 'PROCESSING'
			  AND name > %s
			ORDER BY name ASC
			LIMIT %s
			""",
			(last_name, limit),
			as_dict=True,
		)
		if not candidates:
			break

		cand_names = [r["name"] for r in candidates]
		last_name = cand_names[-1]
		metrics["inspected"] += len(cand_names)

		with strict_sync_transaction(timeout_profile=OUTBOX_TIMEOUTS):
			if is_runtime_lease_active(V1_ACTIVE_LOCK_NAME, now_dt=ref_now):
				metrics["deferred_active_v1"] = True
				return metrics

			placeholders = ", ".join(["%s"] * len(cand_names))
			locked = frappe.db.sql(
				f"""
				SELECT name, status, locked_by, claim_token, locked_at, lease_expires_at,
				       fence_version, retry_count, error_history
				FROM {OUTBOX_TABLE} USE INDEX (PRIMARY)
				WHERE name IN ({placeholders})
				ORDER BY name ASC
				FOR UPDATE SKIP LOCKED
				""",
				tuple(cand_names),
				as_dict=True,
			)
			metrics["skipped_locked"] += max(0, len(cand_names) - len(locked))

			for row in locked:
				if row["status"] != "PROCESSING":
					continue
				locked_at = row.get("locked_at")
				if locked_at is not None and _coerce_datetime(locked_at) > cutoff_dt:
					continue

				next_retry = int(row.get("retry_count") or 0) + 1
				expected_fv = int(row.get("fence_version") or 0)
				msg = (
					f"Legacy V1 PROCESSING row safely recovered after V1 cutover quiescence "
					f"(prior owner={row.get('locked_by')}, locked_at={locked_at})."
				)
				new_hist = append_error_history(
					row.get("error_history"),
					ts=ref_now,
					action="V1_CUTOVER_RECOVERY",
					prev_status="PROCESSING",
					new_status="RETRY_SEND",
					error_category="V1_CUTOVER_RECOVERY",
					actor="recover_legacy_processing_outbox_rows",
					summary=msg,
				)

				execute_fenced_update(
					f"""
					UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
					SET status = 'RETRY_SEND',
					    locked_by = NULL,
					    claim_token = NULL,
					    locked_at = NULL,
					    lease_expires_at = NULL,
					    retry_count = %s,
					    next_retry_at = %s,
					    migrated_v2 = 1,
					    fence_version = COALESCE(fence_version, 0) + 1,
					    error_category = 'V1_CUTOVER_RECOVERY',
					    last_error_summary = %s,
					    error_history = %s,
					    error_log = %s
					WHERE name = %s
					  AND status = 'PROCESSING'
					  AND (claim_token = %s OR (claim_token IS NULL AND %s IS NULL))
					  AND COALESCE(fence_version, 0) = %s
					""",
					(
						next_retry,
						ref_now,
						msg[:350],
						new_hist,
						msg,
						row["name"],
						row.get("claim_token"),
						row.get("claim_token"),
						expected_fv,
					),
					expected_rows=1,
					context=f"recover_legacy_processing:{row['name']}",
				)
				metrics["recovered"] += 1

		if len(candidates) < limit:
			break

	return metrics


def _build_stage1_event_payload(
	row: dict[str, Any],
	branch_id: str,
) -> tuple[dict[str, Any] | None, str | None]:
	"""Convert an Outbox row into a Stage 1 `receive_sync_batch` event dict."""
	row_branch = (row.get("branch_id") or "").strip()
	if not row_branch:
		return None, "Local outbox row is missing required branch_id."
	if row_branch != branch_id:
		return None, f"Local outbox branch_id '{row_branch}' does not match Branch Sync Config.branch_id '{branch_id}'."

	row_owner = (row.get("owner") or "").strip()
	if not row_owner:
		return None, "Local outbox row is missing required owner."
	if row_owner == "Administrator":
		return None, "Local outbox row owner 'Administrator' is not permitted for sync."

	raw_payload = row.get("payload")
	try:
		payload_obj = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
	except Exception as exc:
		return None, f"Local outbox payload JSON decode failed: {exc}"

	if not isinstance(payload_obj, dict):
		return None, "Local outbox payload must decode to a JSON object."

	doc_obj = payload_obj.get("doc")
	if isinstance(doc_obj, dict) and "branch_id" in doc_obj:
		doc_branch = doc_obj.get("branch_id")
		if not isinstance(doc_branch, str) or not doc_branch.strip():
			return None, "Local outbox payload.doc.branch_id cannot be empty when present."
		if doc_branch.strip() != row_branch:
			return None, (
				f"Local outbox payload.doc.branch_id '{doc_branch}' does not match branch '{row_branch}'."
			)

	event_item: dict[str, Any] = {
		"event_id": row["event_id"],
		"branch_seq_id": int(row["seq_id"]),
		"branch_id": row_branch,
		"event_type": row["event_type"],
		"owner": row_owner,
		"payload": payload_obj,
	}

	if row.get("source_doctype"):
		event_item["source_doctype"] = row["source_doctype"]
	if row.get("source_docname"):
		event_item["source_docname"] = row["source_docname"]
	if row.get("merge_log_posting_date"):
		event_item["merge_log_posting_date"] = str(row["merge_log_posting_date"])
	if row.get("merge_log_posting_time"):
		event_item["merge_log_posting_time"] = str(row["merge_log_posting_time"])

	# Legacy `depends_on` holds event_id strings rejected by Stage 1; only forward structured `depends_on_json`.
	raw_deps_json = row.get("depends_on_json")
	if raw_deps_json:
		try:
			parsed_deps = json.loads(raw_deps_json) if isinstance(raw_deps_json, str) else raw_deps_json
		except Exception as exc:
			return None, f"Invalid local depends_on_json: {exc}"
		if not isinstance(parsed_deps, list):
			return None, "Local depends_on_json must be a JSON array."
		event_item["depends_on"] = parsed_deps

	return event_item, None


def _pack_stage1_chunks(
	rows: list[dict[str, Any]],
	branch_id: str,
	*,
	max_payload_bytes: int = DEFAULT_OUTBOX_PAYLOAD_BYTES,
	max_batch_size: int = MAX_OUTBOX_BATCH_SIZE,
) -> tuple[list[dict[str, Any]], list[tuple[dict[str, Any], str]]]:
	"""Validate/serialize rows once into bounded Stage 1 chunks (`<= max_batch_size` & `<= max_payload_bytes`)."""
	byte_ceiling = min(int(max_payload_bytes), MAX_BATCH_PAYLOAD_BYTES)
	count_ceiling = max(1, min(int(max_batch_size), MAX_OUTBOX_BATCH_SIZE))

	envelope_prefix = json.dumps({"branch_id": branch_id, "events": []}, separators=(",", ":")).encode("utf-8")
	envelope_overhead = len(envelope_prefix)
	valid_items: list[tuple[dict[str, Any], dict[str, Any], bytes]] = []
	local_invalid: list[tuple[dict[str, Any], str]] = []

	for row in rows:
		item, err = _build_stage1_event_payload(row, branch_id)
		if err or item is None:
			local_invalid.append((row, err or "Invalid outbox event payload."))
			continue
		item_bytes = json.dumps(item, separators=(",", ":"), default=str).encode("utf-8")
		single_total = envelope_overhead + len(item_bytes)
		if single_total > byte_ceiling:
			local_invalid.append(
				(row, f"Single serialized event ({single_total} bytes) exceeds batch ceiling ({byte_ceiling} bytes).")
			)
			continue
		valid_items.append((row, item, item_bytes))

	chunks: list[dict[str, Any]] = []
	cur_rows: list[dict[str, Any]] = []
	cur_items: list[dict[str, Any]] = []
	cur_item_bytes: list[bytes] = []
	cur_bytes = envelope_overhead

	for row, item, item_bytes in valid_items:
		added_len = len(item_bytes) + (1 if cur_items else 0)
		if cur_items and (len(cur_items) >= count_ceiling or cur_bytes + added_len > byte_ceiling):
			chunks.append({"rows": cur_rows, "events": cur_items, "item_bytes": cur_item_bytes})
			cur_rows = []
			cur_items = []
			cur_item_bytes = []
			cur_bytes = envelope_overhead
			added_len = len(item_bytes)
		cur_rows.append(row)
		cur_items.append(item)
		cur_item_bytes.append(item_bytes)
		cur_bytes += added_len

	if cur_items:
		chunks.append({"rows": cur_rows, "events": cur_items, "item_bytes": cur_item_bytes})

	return chunks, local_invalid


def _build_chunk_raw_json_bytes(branch_id: str, chunk: dict[str, Any]) -> bytes:
	item_bytes: list[bytes] | None = chunk.get("item_bytes")
	if item_bytes is not None:
		prefix = f'{{"branch_id":{json.dumps(branch_id)},"events":['.encode("utf-8")
		return prefix + b",".join(item_bytes) + b"]}"
	body_dict = {"branch_id": branch_id, "events": chunk["events"]}
	return json.dumps(body_dict, separators=(",", ":"), default=str).encode("utf-8")


def _send_stage1_http_batch(
	session: requests.Session,
	config: dict[str, Any],
	events_or_chunk: list[dict[str, Any]] | dict[str, Any],
	*,
	use_gzip: bool = True,
	timeout: tuple[float, float] = (DEFAULT_CONNECT_TIMEOUT_SECONDS, DEFAULT_READ_TIMEOUT_SECONDS),
) -> requests.Response:
	"""Serialize (or reuse pre-serialized bytes), optionally gzip, HMAC-SHA256 sign, and POST to Stage 1."""
	if isinstance(events_or_chunk, dict):
		json_bytes = _build_chunk_raw_json_bytes(config["branch_id"], events_or_chunk)
	else:
		body_dict = {"branch_id": config["branch_id"], "events": events_or_chunk}
		json_bytes = json.dumps(body_dict, separators=(",", ":"), default=str).encode("utf-8")

	raw_body = gzip.compress(json_bytes, compresslevel=6) if use_gzip else json_bytes
	timestamp_str = str(int(time.time()))
	signature = compute_outbox_signature(
		config["branch_id"],
		timestamp_str,
		raw_body,
		config["api_secret"],
	)
	headers = {
		"X-Branch-ID": config["branch_id"],
		"X-Timestamp": timestamp_str,
		"X-Signature": signature,
		# Frappe's pre-dispatch make_form_dict() runs json.loads() on raw bytes whenever
		# Content-Type is application/json, before Stage 1 can gunzip Content-Encoding: gzip.
		"Content-Type": "application/octet-stream" if use_gzip else "application/json",
	}
	if use_gzip:
		headers["Content-Encoding"] = "gzip"

	url = config["cloud_url"].rstrip("/") + "/api/method/jk_sync.api.receiver.receive_sync_batch"
	return session.post(url, data=raw_body, headers=headers, timeout=timeout)


def _outcome_transient(
	row: dict[str, Any],
	now_dt: datetime,
	policy: OutboxRetryPolicy,
	message: str,
	*,
	error_category: str = "TRANSIENT_ERROR",
	increment_retry: bool = True,
	override_delay_seconds: int | None = None,
	action_label: str | None = None,
) -> dict[str, Any]:
	cur_retry = int(row.get("retry_count") or 0)
	next_retry_count = cur_retry + (1 if increment_retry else 0)
	summary = redact_sensitive_text(message, max_len=350)
	full_msg = redact_sensitive_text(message, max_len=2000)

	if increment_retry and policy.should_mark_permanent_on_transient(next_retry_count):
		new_history = append_error_history(
			row.get("error_history"),
			ts=now_dt,
			action=action_label or "RETRY_EXHAUSTED",
			prev_status=row.get("status") or "SENDING",
			new_status="PERMANENT_FAILED",
			error_category=error_category,
			actor="outbox_v2_worker",
			summary=summary,
		)
		return {
			"row": row,
			"status": "PERMANENT_FAILED",
			"cloud_status": None,
			"completed_at": None,
			"next_retry_at": None,
			"retry_count": next_retry_count,
			"error_category": error_category,
			"last_error_summary": summary,
			"error_history": new_history,
			"error_log": full_msg,
		}

	if override_delay_seconds is not None:
		delay = max(1, min(int(policy.max_delay_seconds), int(override_delay_seconds)))
	else:
		delay = policy.compute_next_retry_delay(max(1, next_retry_count))

	new_history = append_error_history(
		row.get("error_history"),
		ts=now_dt,
		action=action_label or ("DEFERRED" if not increment_retry else "RETRY_SCHEDULED"),
		prev_status=row.get("status") or "SENDING",
		new_status="RETRY_SEND",
		error_category=error_category,
		actor="outbox_v2_worker",
		summary=summary,
	)
	return {
		"row": row,
		"status": "RETRY_SEND",
		"cloud_status": None,
		"completed_at": None,
		"next_retry_at": now_dt + timedelta(seconds=delay),
		"retry_count": next_retry_count,
		"error_category": error_category,
		"last_error_summary": summary,
		"error_history": new_history,
		"error_log": full_msg,
	}


def _outcome_permanent(
	row: dict[str, Any],
	message: str,
	*,
	now_dt: datetime | None = None,
	cloud_status: str | None = None,
	error_category: str = "PERMANENT_ERROR",
) -> dict[str, Any]:
	ts = now_dt or _now_db_datetime()
	summary = redact_sensitive_text(message, max_len=350)
	full_msg = redact_sensitive_text(message, max_len=2000)
	new_history = append_error_history(
		row.get("error_history"),
		ts=ts,
		action="PERMANENT_FAILED",
		prev_status=row.get("status") or "SENDING",
		new_status="PERMANENT_FAILED",
		error_category=error_category,
		actor="outbox_v2_worker",
		summary=summary,
	)
	return {
		"row": row,
		"status": "PERMANENT_FAILED",
		"cloud_status": cloud_status,
		"completed_at": None,
		"next_retry_at": None,
		"retry_count": int(row.get("retry_count") or 0),
		"error_category": error_category,
		"last_error_summary": summary,
		"error_history": new_history,
		"error_log": full_msg,
	}


def _map_stage1_result_to_outcome(
	row: dict[str, Any],
	res: dict[str, Any] | None,
	now_dt: datetime,
	policy: OutboxRetryPolicy,
) -> dict[str, Any]:
	if not isinstance(res, dict):
		return _outcome_transient(
			row,
			now_dt,
			policy,
			"Stage 1 batch response missing per-event result; queued for safe idempotent retry.",
			error_category="MISSING_RESULT",
		)

	res_status = res.get("status")
	inbox_status = res.get("inbox_status")

	if res_status == "ACCEPTED":
		return {
			"row": row,
			"status": "SENT_AWAITING_PROCESSING",
			"cloud_status": inbox_status or "RECEIVED",
			"completed_at": None,
			"next_retry_at": None,
			"retry_count": int(row.get("retry_count") or 0),
			"error_category": None,
			"last_error_summary": None,
			"error_history": row.get("error_history"),
			"error_log": None,
		}

	if res_status == "DUPLICATE_ACK":
		if inbox_status == "PROCESSED":
			return {
				"row": row,
				"status": "PROCESSED",
				"cloud_status": "PROCESSED",
				"completed_at": now_dt,
				"next_retry_at": None,
				"retry_count": int(row.get("retry_count") or 0),
				"error_category": None,
				"last_error_summary": None,
				"error_history": row.get("error_history"),
				"error_log": None,
			}
		if inbox_status == "BLOCKED_BY_DEPENDENCY":
			summary = "Cloud marked upstream dependency blocked."
			return {
				"row": row,
				"status": "BLOCKED_CLOUD",
				"cloud_status": inbox_status,
				"completed_at": None,
				"next_retry_at": None,
				"retry_count": int(row.get("retry_count") or 0),
				"error_category": "DEPENDENCY_BLOCKED",
				"last_error_summary": summary,
				"error_history": append_error_history(
					row.get("error_history"),
					ts=now_dt,
					action="CLOUD_BLOCKED",
					prev_status="SENDING",
					new_status="BLOCKED_CLOUD",
					error_category="DEPENDENCY_BLOCKED",
					actor="cloud_stage1",
					summary=summary,
				),
				"error_log": None,
			}
		if inbox_status == "DEAD_LETTER":
			msg = res.get("message") or "Cloud Stage 2/3 dead-lettered event."
			summary = redact_sensitive_text(msg, max_len=350)
			return {
				"row": row,
				"status": "DEAD_LETTER_CLOUD",
				"cloud_status": inbox_status,
				"completed_at": None,
				"next_retry_at": None,
				"retry_count": int(row.get("retry_count") or 0),
				"error_category": "CLOUD_DEAD_LETTER",
				"last_error_summary": summary,
				"error_history": append_error_history(
					row.get("error_history"),
					ts=now_dt,
					action="CLOUD_DEAD_LETTER",
					prev_status="SENDING",
					new_status="DEAD_LETTER_CLOUD",
					error_category="CLOUD_DEAD_LETTER",
					actor="cloud_stage1",
					summary=summary,
				),
				"error_log": redact_sensitive_text(msg),
			}
		return {
			"row": row,
			"status": "SENT_AWAITING_PROCESSING",
			"cloud_status": inbox_status or "RECEIVED",
			"completed_at": None,
			"next_retry_at": None,
			"retry_count": int(row.get("retry_count") or 0),
			"error_category": None,
			"last_error_summary": None,
			"error_history": row.get("error_history"),
			"error_log": None,
		}

	if res_status == "REJECTED":
		error_code = res.get("error_code") or "REJECTED"
		msg = f"{error_code}: {res.get('message') or 'Rejected by Cloud Stage 1.'}"
		if error_code in PERMANENT_STAGE1_ERROR_CODES:
			return _outcome_permanent(
				row,
				msg,
				now_dt=now_dt,
				cloud_status=str(error_code)[:50],
				error_category=str(error_code)[:64],
			)
		return _outcome_transient(
			row,
			now_dt,
			policy,
			msg,
			error_category=str(error_code)[:64],
		)

	return _outcome_transient(
		row,
		now_dt,
		policy,
		f"Unexpected Stage 1 per-event status '{res_status}'.",
		error_category="UNEXPECTED_STAGE1_STATUS",
	)


def _apply_outbox_outcomes_in_tx(
	outcomes: list[dict[str, Any]],
	worker_id: str,
	claim_token: str,
) -> dict[str, int]:
	"""Persist claimed batch outcomes using bulk `USE INDEX (PRIMARY)` fenced updates with per-row fallback."""
	counts = {
		"applied": 0,
		"sent_awaiting": 0,
		"processed": 0,
		"retry_send": 0,
		"permanent_failed": 0,
		"blocked_cloud": 0,
		"dead_letter_cloud": 0,
		"fencing_lost": 0,
	}
	if not outcomes:
		return counts

	def _record_status(st: str) -> None:
		counts["applied"] += 1
		if st == "SENT_AWAITING_PROCESSING":
			counts["sent_awaiting"] += 1
		elif st == "PROCESSED":
			counts["processed"] += 1
		elif st == "RETRY_SEND":
			counts["retry_send"] += 1
		elif st == "PERMANENT_FAILED":
			counts["permanent_failed"] += 1
		elif st == "BLOCKED_CLOUD":
			counts["blocked_cloud"] += 1
		elif st == "DEAD_LETTER_CLOUD":
			counts["dead_letter_cloud"] += 1

	groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
	for out in outcomes:
		row = out["row"]
		key = (
			out["status"],
			out["cloud_status"],
			out["completed_at"],
			out["next_retry_at"],
			out["retry_count"],
			out.get("error_category"),
			out.get("last_error_summary"),
			out.get("error_history"),
			out["error_log"],
			int(row.get("fence_version") or 0),
		)
		groups.setdefault(key, []).append(out)

	for _dl_attempt in range(3):
		counts = {
			"applied": 0,
			"sent_awaiting": 0,
			"processed": 0,
			"retry_send": 0,
			"permanent_failed": 0,
			"blocked_cloud": 0,
			"dead_letter_cloud": 0,
			"fencing_lost": 0,
		}
		try:
			with strict_sync_transaction(timeout_profile=OUTBOX_TIMEOUTS):
				for key, grp in groups.items():
					(
						target_status,
						cloud_status,
						completed_at,
						next_retry_at,
						retry_count,
						error_category,
						last_error_summary,
						error_history,
						error_log,
						expected_fv,
					) = key
					grp_sorted = sorted(grp, key=lambda o: o["row"]["name"])
					names = [o["row"]["name"] for o in grp_sorted]
					placeholders = ", ".join(["%s"] * len(names))
					try:
						frappe.db.sql("SAVEPOINT ob_v2_grp")
						execute_fenced_update(
							f"""
							UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
							SET status = %s,
							    cloud_status = %s,
							    completed_at = %s,
							    next_retry_at = %s,
							    retry_count = %s,
							    error_category = %s,
							    last_error_summary = %s,
							    error_history = %s,
							    error_log = %s,
							    locked_by = NULL,
							    claim_token = NULL,
							    locked_at = NULL,
							    lease_expires_at = NULL,
							    fence_version = COALESCE(fence_version, 0) + 1
							WHERE name IN ({placeholders})
							  AND status = 'SENDING'
							  AND locked_by = %s
							  AND claim_token = %s
							  AND COALESCE(fence_version, 0) = %s
							""",
							(
								target_status,
								cloud_status,
								completed_at,
								next_retry_at,
								retry_count,
								error_category,
								last_error_summary,
								error_history,
								error_log,
								*names,
								worker_id,
								claim_token,
								expected_fv,
							),
							expected_rows=len(names),
							context="apply_outbox_outcomes_bulk",
						)
						frappe.db.sql("RELEASE SAVEPOINT ob_v2_grp")
						for _ in grp_sorted:
							_record_status(target_status)
					except FencingLostError:
						frappe.db.sql("ROLLBACK TO SAVEPOINT ob_v2_grp")
						frappe.db.sql("RELEASE SAVEPOINT ob_v2_grp")
						for out in grp_sorted:
							row = out["row"]
							row_fv = int(row.get("fence_version") or 0)
							try:
								execute_fenced_update(
									f"""
									UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
									SET status = %s,
									    cloud_status = %s,
									    completed_at = %s,
									    next_retry_at = %s,
									    retry_count = %s,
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
									  AND status = 'SENDING'
									  AND locked_by = %s
									  AND claim_token = %s
									  AND COALESCE(fence_version, 0) = %s
									""",
									(
										out["status"],
										out["cloud_status"],
										out["completed_at"],
										out["next_retry_at"],
										out["retry_count"],
										out.get("error_category"),
										out.get("last_error_summary"),
										out.get("error_history"),
										out["error_log"],
										row["name"],
										worker_id,
										claim_token,
										row_fv,
									),
									expected_rows=1,
									context=f"apply_outbox_outcome:{row['name']}",
								)
								_record_status(out["status"])
							except FencingLostError:
								counts["fencing_lost"] += 1
			break
		except frappe.QueryDeadlockError:
			if _dl_attempt >= 2:
				raise
			time.sleep(random.uniform(0.005, 0.025))

	return counts


def _parse_retry_after_seconds(response: requests.Response) -> int | None:
	headers = getattr(response, "headers", None)
	if not headers:
		return None
	raw = headers.get("Retry-After") if hasattr(headers, "get") else None
	if raw is None:
		return None
	try:
		val = int(float(str(raw).strip()))
		return max(1, val)
	except Exception:
		return None


def _classify_http_response_for_chunk(
	chunk_rows: list[dict[str, Any]],
	response: requests.Response,
	now_dt: datetime,
	policy: OutboxRetryPolicy,
) -> tuple[list[dict[str, Any]], bool]:
	"""Translate an HTTP response into per-row outcomes and whether to halt further batches in pass."""
	status_code = int(getattr(response, "status_code", 0) or 0)
	parsed_json: dict[str, Any] | None = None
	try:
		candidate = response.json()
		if isinstance(candidate, dict):
			parsed_json = candidate.get("message") if isinstance(candidate.get("message"), dict) else candidate
	except Exception:
		parsed_json = None

	if status_code == 200:
		if parsed_json is None or not isinstance(parsed_json.get("results"), list):
			err = redact_sensitive_text(
				f"Malformed HTTP 200 JSON from Stage 1: {getattr(response, 'text', '')}"
			)
			return (
				[
					_outcome_transient(
						r,
						now_dt,
						policy,
						err or "Malformed Stage 1 response",
						error_category="MALFORMED_RESPONSE",
					)
					for r in chunk_rows
				],
				False,
			)
		expected_ids = {r["event_id"] for r in chunk_rows}
		by_event_id: dict[str, dict[str, Any]] = {}
		duplicate_ids: set[str] = set()
		for item in parsed_json["results"]:
			if not isinstance(item, dict):
				continue
			eid = item.get("event_id")
			if not eid or eid not in expected_ids:
				continue
			if eid in by_event_id:
				duplicate_ids.add(eid)
			else:
				by_event_id[eid] = item

		outcomes: list[dict[str, Any]] = []
		for row in chunk_rows:
			eid = row["event_id"]
			if eid in duplicate_ids:
				outcomes.append(
					_outcome_transient(
						row,
						now_dt,
						policy,
						f"Stage 1 returned duplicate result entries for '{eid}'; queued for idempotent retry.",
						error_category="AMBIGUOUS_DUPLICATE_RESULT",
					)
				)
			else:
				outcomes.append(
					_map_stage1_result_to_outcome(row, by_event_id.get(eid), now_dt, policy)
				)
		return outcomes, False

	error_code = parsed_json.get("error_code") if parsed_json else None
	error_msg = (
		f"HTTP {status_code} ({error_code}): {parsed_json.get('message')}"
		if parsed_json and (error_code or parsed_json.get("message"))
		else f"HTTP {status_code}: {getattr(response, 'text', '')}"
	)

	if status_code == 403 and error_code == "NOT_CLOUD_SERVER":
		return (
			[
				_outcome_transient(
					r,
					now_dt,
					policy,
					error_msg,
					error_category="NOT_CLOUD_SERVER",
				)
				for r in chunk_rows
			],
			True,
		)

	if status_code in (401, 403):
		outcomes = [
			_outcome_permanent(
				r,
				error_msg,
				now_dt=now_dt,
				cloud_status=str(error_code or f"HTTP_{status_code}")[:50],
				error_category="AUTH_ERROR",
			)
			for r in chunk_rows
		]
		for out in outcomes:
			out["aborted_reason"] = f"HTTP_{status_code}"
		return outcomes, True

	if status_code == 413:
		return (
			[
				_outcome_permanent(
					r,
					error_msg,
					now_dt=now_dt,
					cloud_status="PAYLOAD_TOO_LARGE",
					error_category="PAYLOAD_TOO_LARGE",
				)
				if len(chunk_rows) == 1
				else _outcome_transient(
					r,
					now_dt,
					policy,
					error_msg,
					error_category="PAYLOAD_TOO_LARGE",
				)
				for r in chunk_rows
			],
			False,
		)

	if status_code == 429:
		retry_after = _parse_retry_after_seconds(response)
		return (
			[
				_outcome_transient(
					r,
					now_dt,
					policy,
					error_msg,
					error_category="RATE_LIMITED",
					override_delay_seconds=retry_after,
				)
				for r in chunk_rows
			],
			True,
		)

	err_cat = f"HTTP_{status_code}" if status_code else "HTTP_ERROR"
	if 400 <= status_code < 500 and status_code not in (408, 413, 429):
		return (
			[
				_outcome_permanent(
					r,
					error_msg,
					now_dt=now_dt,
					cloud_status=str(error_code or err_cat)[:50],
					error_category=err_cat,
				)
				for r in chunk_rows
			],
			False,
		)

	return (
		[
			_outcome_transient(
				r,
				now_dt,
				policy,
				error_msg,
				error_category=err_cat,
			)
			for r in chunk_rows
		],
		status_code >= 500,
	)


def _send_chunk_with_split(
	http_session: requests.Session,
	config: dict[str, Any],
	chunk: dict[str, Any],
	*,
	use_gzip: bool,
	timeout: tuple[float, float],
	policy: OutboxRetryPolicy,
	metrics: dict[str, Any],
) -> tuple[list[dict[str, Any]], bool]:
	"""Send one chunk, safely bisecting multi-event chunks on HTTP 413 / BATCH_TOO_LARGE."""
	chunk_rows = chunk["rows"]
	chunk_events = chunk["events"]
	metrics["http_requests"] += 1
	response = _send_stage1_http_batch(
		http_session,
		config,
		chunk if "item_bytes" in chunk else chunk_events,
		use_gzip=use_gzip,
		timeout=timeout,
	)
	now_dt = _now_db_datetime()
	status_code = int(getattr(response, "status_code", 0) or 0)

	is_oversized = status_code == 413
	if status_code == 400:
		try:
			cand = response.json()
			env = cand.get("message") if isinstance(cand, dict) and isinstance(cand.get("message"), dict) else cand
			if isinstance(env, dict) and env.get("error_code") == "BATCH_TOO_LARGE":
				is_oversized = True
		except Exception:
			pass

	if is_oversized and len(chunk_rows) > 1:
		mid = len(chunk_rows) // 2
		item_bytes = chunk.get("item_bytes")
		left_chunk: dict[str, Any] = {"rows": chunk_rows[:mid], "events": chunk_events[:mid]}
		right_chunk: dict[str, Any] = {"rows": chunk_rows[mid:], "events": chunk_events[mid:]}
		if item_bytes is not None:
			left_chunk["item_bytes"] = item_bytes[:mid]
			right_chunk["item_bytes"] = item_bytes[mid:]

		left_outcomes, halt_left = _send_chunk_with_split(
			http_session, config, left_chunk, use_gzip=use_gzip, timeout=timeout, policy=policy, metrics=metrics
		)
		if halt_left:
			for rem in right_chunk["rows"]:
				left_outcomes.append(
					_outcome_transient(
						rem,
						now_dt,
						policy,
						"Deferred after circuit break on split sibling chunk.",
						error_category="CIRCUIT_BREAK_DEFERRED",
						increment_retry=False,
					)
				)
			return left_outcomes, True

		right_outcomes, halt_right = _send_chunk_with_split(
			http_session, config, right_chunk, use_gzip=use_gzip, timeout=timeout, policy=policy, metrics=metrics
		)
		return left_outcomes + right_outcomes, halt_right

	outcomes, halt_pass = _classify_http_response_for_chunk(chunk_rows, response, now_dt, policy)
	return outcomes, halt_pass


def run_outbox_v2_pass(
	*,
	worker_id: str | None = None,
	batch_size: int | None = None,
	max_events: int = DEFAULT_MAX_EVENTS_PER_PASS,
	max_batches: int = DEFAULT_MAX_BATCHES_PER_PASS,
	max_duration_seconds: float = DEFAULT_MAX_DURATION_SECONDS,
	lease_seconds: int = DEFAULT_OUTBOX_LEASE_SECONDS,
	max_payload_bytes: int = DEFAULT_OUTBOX_PAYLOAD_BYTES,
	use_gzip: bool = True,
	connect_timeout: float = DEFAULT_CONNECT_TIMEOUT_SECONDS,
	read_timeout: float = DEFAULT_READ_TIMEOUT_SECONDS,
	recover_expired: bool = True,
	recover_legacy_processing: bool = True,
	retry_policy: OutboxRetryPolicy | None = None,
	session: requests.Session | None = None,
) -> dict[str, Any]:
	"""Run one bounded Local Outbox V2 worker pass on a branch server."""
	start_mono = time.monotonic()
	resolved_worker = worker_id or f"obv2-{frappe.generate_hash(length=10)}"
	policy = retry_policy or DEFAULT_RETRY_POLICY

	metrics: dict[str, Any] = {
		"skipped": False,
		"worker_id": resolved_worker,
		"aborted_reason": None,
		"batches": 0,
		"http_requests": 0,
		"claimed": 0,
		"sent_awaiting": 0,
		"processed": 0,
		"retry_send": 0,
		"permanent_failed": 0,
		"blocked_cloud": 0,
		"dead_letter_cloud": 0,
		"fencing_lost": 0,
		"recovered_expired": 0,
		"recovered_legacy_processing": 0,
		"duration_seconds": 0.0,
	}

	config = get_sync_config_snapshot()
	if cint(config["is_cloud"]) == 1:
		metrics["skipped"] = True
		metrics["aborted_reason"] = "IS_CLOUD_SERVER"
		metrics["duration_seconds"] = round(time.monotonic() - start_mono, 4)
		return metrics

	# Stage 1 authenticates via branch_id + cloud_url + api_secret HMAC; api_key is optional.
	if not config["branch_id"] or not config["cloud_url"] or not config["api_secret"]:
		metrics["aborted_reason"] = "INCOMPLETE_CONFIG"
		frappe.log_error(
			title="Outbox V2 Worker Config Error",
			message=redact_sensitive_text(
				f"Aborted Outbox V2 pass: incomplete Branch Sync Config (branch_id={bool(config['branch_id'])}, "
				f"cloud_url={bool(config['cloud_url'])}, api_secret={bool(config['api_secret'])})."
			),
		)
		metrics["duration_seconds"] = round(time.monotonic() - start_mono, 4)
		return metrics

	if recover_expired:
		rec_metrics = recover_expired_outbox_leases(retry_policy=policy)
		metrics["recovered_expired"] = rec_metrics["recovered"]

	if recover_legacy_processing and is_outbox_v2_enabled(config):
		leg_metrics = recover_legacy_processing_outbox_rows(require_v2_enabled=False)
		metrics["recovered_legacy_processing"] = int(leg_metrics.get("recovered") or 0)

	resolved_batch_size = _clamp_batch_size(batch_size if batch_size is not None else config["batch_size"])
	max_events_cap = max(1, int(max_events))
	max_batches_cap = max(1, int(max_batches))
	timeout_tuple = (float(connect_timeout), float(read_timeout))

	from jk_sync.sync.heartbeat import WorkerHeartbeatSession, record_metric_bucket

	owns_session = session is None
	http_session = session or requests.Session()
	with WorkerHeartbeatSession(
		worker_type="OUTBOX_SENDER",
		queue_name="scheduled_outbox",
		role="BRANCH",
		worker_id=None,
		job_id="outbox-pass",
		persist_db=True,
	) as hb:
		try:
			while metrics["batches"] < max_batches_cap and metrics["claimed"] < max_events_cap:
				if time.monotonic() - start_mono >= float(max_duration_seconds):
					metrics["aborted_reason"] = "TIME_BUDGET_REACHED"
					break

				remaining_events = max_events_cap - metrics["claimed"]
				req_batch_size = min(resolved_batch_size, remaining_events)
				claim_token = str(uuid.uuid4())

				claimed_rows = claim_next_outbox_batch_v2(
					resolved_worker,
					claim_token,
					batch_size=req_batch_size,
					lease_seconds=lease_seconds,
					branch_id=config["branch_id"],
				)
				if not claimed_rows:
					break

				metrics["batches"] += 1
				metrics["claimed"] += len(claimed_rows)
				batch_start_mono = time.monotonic()
				hb.set_busy(
					job_id=f"outbox-batch:{claim_token[:8]}",
					event_id=claimed_rows[0]["name"],
					extra={
						"branch_id": config["branch_id"],
						"current_batch_size": len(claimed_rows),
						"first_seq": claimed_rows[0].get("local_seq_id"),
					},
					persist_db=False,
				)

				chunks, local_invalid = _pack_stage1_chunks(
					claimed_rows,
					config["branch_id"],
					max_payload_bytes=max_payload_bytes,
					max_batch_size=resolved_batch_size,
				)

				outcomes: list[dict[str, Any]] = []
				now_dt = _now_db_datetime()
				for invalid_row, err_msg in local_invalid:
					outcomes.append(
						_outcome_permanent(
							invalid_row,
							err_msg,
							now_dt=now_dt,
							cloud_status="LOCAL_INVALID",
							error_category="LOCAL_PAYLOAD_INVALID",
						)
					)

				circuit_broken = False
				lease_lost = False
				for idx, chunk in enumerate(chunks):
					chunk_rows = chunk["rows"]
					if circuit_broken:
						rem_now = _now_db_datetime()
						reason_msg = (
							"Released after sibling chunk lease renewal failed."
							if lease_lost
							else "Deferred after circuit break on earlier batch chunk."
						)
						cat = "LEASE_LOST" if lease_lost else "CIRCUIT_BREAK_DEFERRED"
						for rem_row in chunk_rows:
							outcomes.append(
								_outcome_transient(
									rem_row,
									rem_now,
									policy,
									reason_msg,
									error_category=cat,
									increment_retry=False,
								)
							)
						continue

					if idx > 0:
						try:
							renew_outbox_batch_lease(
								claimed_rows,
								resolved_worker,
								claim_token,
								lease_seconds=lease_seconds,
							)
						except FencingLostError:
							circuit_broken = True
							lease_lost = True
							metrics["aborted_reason"] = "LEASE_LOST"
							rem_now = _now_db_datetime()
							for rem_row in chunk_rows:
								outcomes.append(
									_outcome_transient(
										rem_row,
										rem_now,
										policy,
										"Released after batch lease renewal failed on sibling chunk.",
										error_category="LEASE_LOST",
										increment_retry=False,
									)
								)
							continue

					try:
						chunk_outcomes, halt_pass = _send_chunk_with_split(
							http_session,
							config,
							chunk,
							use_gzip=use_gzip,
							timeout=timeout_tuple,
							policy=policy,
							metrics=metrics,
						)
						outcomes.extend(chunk_outcomes)
						if any(o["status"] in ("SENT_AWAITING_PROCESSING", "PROCESSED") for o in chunk_outcomes):
							try:
								record_runtime_marker(MARKER_CLOUD_LAST_COMM, config["branch_id"])
								record_runtime_marker(MARKER_OUTBOX_LAST_SUCCESS, config["branch_id"])
								frappe.db.commit()
							except Exception:
								pass
						if halt_pass:
							circuit_broken = True
							err_cat = next(
								(
									o.get("aborted_reason") or o.get("error_category")
									for o in chunk_outcomes
									if o.get("aborted_reason") or o.get("error_category")
								),
								"HTTP_ERROR",
							)
							metrics["aborted_reason"] = str(err_cat)
					except requests.exceptions.RequestException as exc:
						err_now = _now_db_datetime()
						err_msg = redact_sensitive_text(f"Network/timeout error sending batch: {exc}") or "Network error"
						for r in chunk_rows:
							outcomes.append(
								_outcome_transient(
									r,
									err_now,
									policy,
									err_msg,
									error_category="NETWORK_ERROR",
								)
							)
						circuit_broken = True
						metrics["aborted_reason"] = "NETWORK_ERROR"
					except Exception as exc:
						err_now = _now_db_datetime()
						err_msg = (
							redact_sensitive_text(f"Unexpected runtime error sending batch: {type(exc).__name__}: {exc}")
							or "Unexpected runtime error"
						)
						try:
							frappe.log_error(title="Outbox V2 Batch Send Error", message=err_msg)
						except Exception:
							pass
						for r in chunk_rows:
							outcomes.append(
								_outcome_transient(
									r,
									err_now,
									policy,
									err_msg,
									error_category="UNEXPECTED_RUNTIME_ERROR",
								)
							)
						circuit_broken = True
						metrics["aborted_reason"] = "UNEXPECTED_RUNTIME_ERROR"

				if outcomes:
					applied = _apply_outbox_outcomes_in_tx(outcomes, resolved_worker, claim_token)
					for field in (
						"sent_awaiting",
						"processed",
						"retry_send",
						"permanent_failed",
						"blocked_cloud",
						"dead_letter_cloud",
						"fencing_lost",
					):
						metrics[field] += applied[field]

					err_cats: dict[str, int] = {}
					for o in outcomes:
						cat = o.get("error_category")
						if cat:
							err_cats[str(cat)] = err_cats.get(str(cat), 0) + 1
					batch_ms = int(round((time.monotonic() - batch_start_mono) * 1000))
					record_metric_bucket(
						role="BRANCH",
						branch_id=config["branch_id"],
						event_type="OUTBOX_BATCH",
						accepted=int(applied["sent_awaiting"]),
						processed=int(applied["processed"]),
						retried=int(applied["retry_send"]),
						failed=int(applied["permanent_failed"]),
						blocked=int(applied["blocked_cloud"]),
						dead_letter=int(applied["dead_letter_cloud"]),
						duration_ms_samples=[batch_ms],
						error_categories=err_cats or None,
					)
					batch_extra = {
						"branch_id": config["branch_id"],
						"last_batch_size": len(claimed_rows),
						"last_batch_result": applied,
						"aborted_reason": metrics.get("aborted_reason"),
						"network_errors": sum(1 for o in outcomes if o.get("error_category") == "NETWORK_ERROR"),
						"auth_errors": sum(
							1
							for o in outcomes
							if str(o.get("error_category") or "").startswith("AUTH")
							or str(o.get("error_category") or "") in ("UNAUTHORIZED", "FORBIDDEN")
						),
					}
					if circuit_broken or (applied["sent_awaiting"] + applied["processed"] == 0 and applied["retry_send"] + applied["permanent_failed"] > 0):
						hb.record_failure(
							f"outbox-batch:{claim_token[:8]}",
							metrics.get("aborted_reason") or "Outbox batch delivery failed",
							count=1,
							persist_db=False,
						)
						with hb._state_lock:
							hb._extra.update(batch_extra)
					else:
						hb.record_success(
							f"outbox-batch:{claim_token[:8]}",
							count=1,
							extra=batch_extra,
						)

				if circuit_broken:
					break
		finally:
			if owns_session:
				http_session.close()

	metrics["duration_seconds"] = round(time.monotonic() - start_mono, 4)
	return metrics


def _legacy_process_outbox() -> None:
	"""Legacy single-event Outbox loop preserved when `sync_v2_enabled = 0`."""
	worker_uuid = frappe.generate_hash(length=12)
	claim_token = str(uuid.uuid4())
	v1_lease = acquire_runtime_lease(
		V1_ACTIVE_LOCK_NAME,
		worker_uuid,
		claim_token,
		lease_seconds=120,
	)

	try:
		frappe.db.sql(
			"""
			UPDATE `tabBranch Sync Outbox`
			SET status = 'PROCESSING',
			    locked_by = %s,
			    claim_token = %s,
			    locked_at = NOW()
			WHERE status IN ('PENDING', 'RETRYABLE_FAILED')
			OR (status = 'PROCESSING' AND locked_at < NOW() - INTERVAL 5 MINUTE)
			LIMIT 50
			""",
			(worker_uuid, claim_token),
		)
		frappe.db.commit()

		events = frappe.db.sql(
			"""
			SELECT name, event_type, payload, depends_on, owner
			FROM `tabBranch Sync Outbox`
			WHERE status = 'PROCESSING'
			AND locked_by = %s
			AND claim_token = %s
			""",
			(worker_uuid, claim_token),
			as_dict=True,
		)

		if not events:
			return

		config = frappe.get_single("Branch Sync Config")
		if (
			not config.cloud_url
			or not config.get_password("api_secret")
			or not config.branch_id
		):
			frappe.log_error(
				title="Outbox Worker Debug",
				message=f"Aborted: Config values missing. URL: {config.cloud_url}",
			)
			frappe.db.sql(
				"UPDATE `tabBranch Sync Outbox` SET status='PENDING', locked_at=NULL "
				"WHERE claim_token=%s AND status='PROCESSING'",
				(claim_token,),
			)
			frappe.db.commit()
			return

		cloud_url = config.cloud_url.rstrip("/") + "/api/method/jk_sync.api.receiver.receive_sync_event"

		try:
			ping_url = config.cloud_url.rstrip("/")
			requests.head(ping_url, timeout=10)
		except requests.exceptions.RequestException as e:
			frappe.log_error(title="Outbox Worker Debug", message=f"Aborted: Network down. {str(e)}")
			frappe.db.sql(
				"UPDATE `tabBranch Sync Outbox` SET status='RETRYABLE_FAILED', locked_at=NULL "
				"WHERE claim_token=%s AND status='PROCESSING'",
				(claim_token,),
			)
			frappe.db.commit()
			return

		for event in events:
			if is_outbox_v2_enabled():
				frappe.db.sql(
					"UPDATE `tabBranch Sync Outbox` SET status='RETRY_SEND', locked_at=NULL, claim_token=NULL, locked_by=NULL "
					"WHERE claim_token=%s AND status='PROCESSING'",
					(claim_token,),
				)
				frappe.db.commit()
				break

			if event.depends_on:
				try:
					deps = json.loads(event.depends_on)
					if deps:
						unmet = frappe.db.sql(
							"""
							SELECT name FROM `tabBranch Sync Outbox`
							WHERE name IN %s AND status != 'PROCESSED'
							""",
							(tuple(deps),),
						)
						if unmet:
							failed_deps = frappe.db.sql(
								"""
								SELECT name FROM `tabBranch Sync Outbox`
								WHERE name IN %s AND status = 'PERMANENT_FAILED'
								""",
								(tuple(deps),),
							)
							if failed_deps:
								mark_status(
									event.name,
									claim_token,
									"PERMANENT_FAILED",
									f"Dependency permanently failed: {failed_deps[0][0]}",
								)
							else:
								mark_status(
									event.name,
									claim_token,
									"PENDING",
									"Waiting for dependencies to process.",
								)
							continue
				except Exception:
					pass

			frappe.db.sql(
				"""
				UPDATE `tabBranch Sync Outbox` SET locked_at = NOW()
				WHERE name = %s AND claim_token = %s AND status = 'PROCESSING'
				""",
				(event.name, claim_token),
			)
			cur = getattr(frappe.db, "_cursor", None)
			affected = int(cur.rowcount) if cur is not None and cur.rowcount is not None else 0
			if affected == 0:
				continue

			frappe.db.commit()

			payload_json = event.payload
			try:
				payload_dict = json.loads(payload_json)
				payload_dict["event_id"] = event.name
				payload_dict["event_type"] = event.event_type
				payload_dict["owner"] = event.owner
				payload_json = frappe.as_json(payload_dict)
			except Exception:
				mark_status(event.name, claim_token, "PERMANENT_FAILED", "Invalid JSON payload.")
				continue

			timestamp = str(int(time.time()))
			canonical = f"{config.branch_id}{timestamp}{payload_json}"
			signature = hmac.new(
				config.get_password("api_secret").encode("utf-8"),
				canonical.encode("utf-8"),
				hashlib.sha256,
			).hexdigest()

			headers = {
				"X-Branch-ID": config.branch_id,
				"X-Timestamp": timestamp,
				"X-Signature": signature,
				"Content-Type": "application/json",
			}

			try:
				response = requests.post(cloud_url, data=payload_json, headers=headers, timeout=30)

				if response.status_code == 200:
					resp_data = response.json().get("message", {})
					if resp_data.get("status") in ("PROCESSED", "DUPLICATE_ACK"):
						mark_status(event.name, claim_token, "SUCCESS", "Processed successfully.")
					elif resp_data.get("status") == "RETRYABLE_FAILED":
						mark_status(event.name, claim_token, "RETRYABLE_FAILED", resp_data.get("message"))
					elif resp_data.get("status") == "PERMANENT_FAILED":
						mark_status(event.name, claim_token, "PERMANENT_FAILED", resp_data.get("message"))
					else:
						mark_status(
							event.name, claim_token, "RETRYABLE_FAILED", f"Unknown response: {response.text}"
						)
				elif response.status_code in (401, 403):
					mark_status(event.name, claim_token, "PERMANENT_FAILED", f"Auth Error: {response.text}")
				else:
					mark_status(
						event.name,
						claim_token,
						"RETRYABLE_FAILED",
						f"HTTP {response.status_code}: {response.text}",
					)

			except requests.exceptions.RequestException as e:
				mark_status(event.name, claim_token, "RETRYABLE_FAILED", f"Network Error: {str(e)}")
				frappe.db.sql(
					"UPDATE `tabBranch Sync Outbox` SET status='RETRYABLE_FAILED', locked_at=NULL "
					"WHERE claim_token=%s AND status='PROCESSING'",
					(claim_token,),
				)
				frappe.db.commit()
				break
	finally:
		if v1_lease.get("acquired"):
			release_runtime_lease(
				V1_ACTIVE_LOCK_NAME,
				worker_uuid,
				claim_token,
				int(v1_lease["fence_version"]),
			)


def process_outbox(*, use_scheduler_lock: bool = True) -> dict[str, Any] | None:
	"""Scheduled outbox worker entrypoint (`hooks.py`).

	Uses a fenced lease (`outbox_v2_scheduler`) so overlapping cron executions cannot pile
	up on a branch worker, without interfering with explicit multi-worker `run_outbox_v2_pass()`.
	"""
	if not is_outbox_v2_enabled():
		_legacy_process_outbox()
		return None

	if not use_scheduler_lock:
		return run_outbox_v2_pass()

	owner_id = f"sched-{frappe.generate_hash(length=8)}"
	lock_token = str(uuid.uuid4())
	lease = acquire_runtime_lease(
		SCHEDULER_LOCK_NAME,
		owner_id,
		lock_token,
		lease_seconds=DEFAULT_SCHEDULER_LEASE_SECONDS,
	)
	if not lease.get("acquired"):
		return {
			"skipped": True,
			"reason": "SCHEDULER_LOCK_HELD",
			"existing_owner": lease.get("existing_owner"),
		}

	fence_v = int(lease["fence_version"])
	try:
		result = run_outbox_v2_pass(worker_id=owner_id)
		return result
	finally:
		release_runtime_lease(SCHEDULER_LOCK_NAME, owner_id, lock_token, fence_v)


def scheduled_poll_status_feedback() -> dict[str, Any] | None:
	"""Scheduled branch entrypoint to poll Cloud status feedback safely with overlap fencing."""
	if not is_outbox_v2_enabled():
		return None
	from jk_sync.sync.status_feed import poll_branch_status_feedback

	owner_id = f"status-{frappe.generate_hash(length=8)}"
	lock_token = str(uuid.uuid4())
	lease = acquire_runtime_lease("status_poll_scheduler", owner_id, lock_token, lease_seconds=60)
	if not lease.get("acquired"):
		return {"skipped": True, "reason": "STATUS_POLL_LOCK_HELD"}

	fence_v = int(lease["fence_version"])
	from jk_sync.sync.heartbeat import WorkerHeartbeatSession

	try:
		with WorkerHeartbeatSession(
			worker_type="STATUS_POLLER",
			queue_name="scheduled_status_poll",
			role="BRANCH",
			worker_id=None,
			job_id="status-poll",
			persist_db=True,
		) as hb:
			res = poll_branch_status_feedback()
			if isinstance(res, dict) and res.get("error"):
				hb.record_failure("status-poll", str(res.get("error")), persist_db=False)
			else:
				hb.record_success(
					"status-poll",
					extra=(res if isinstance(res, dict) else {"result": str(res)}),
				)
			return res
	finally:
		release_runtime_lease("status_poll_scheduler", owner_id, lock_token, fence_v)


def mark_status(event_id, claim_token, status, error_log=None):
	"""Legacy single-row outbox status update helper (fenced on PROCESSING + claim_token)."""
	if status == "SUCCESS":
		status = "PROCESSED"

	frappe.db.sql(
		"""
		UPDATE `tabBranch Sync Outbox`
		SET status = %s, error_log = %s
		WHERE name = %s AND claim_token = %s AND status = 'PROCESSING'
		""",
		(status, error_log, event_id, claim_token),
	)
	frappe.db.commit()
