"""Shared runtime fencing leases, secret redaction, error history, and telemetry markers."""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta
from typing import Any

import frappe
from frappe.utils import now_datetime

from jk_sync.db.tx import FencingLostError, execute_fenced_update, strict_sync_transaction

RUNTIME_LOCK_TABLE = "`jk_sync_runtime_lock`"
MAX_ERROR_HISTORY_ENTRIES = 20

_AUTH_HEADER_RE = re.compile(
	r"(?im)\b(authorization|x-signature|x-api-key|api_secret)\b\s*[:=]\s*([^\r\n,;]+)"
)
_BEARER_TOKEN_RE = re.compile(r"(?i)\bbearer\s+[a-z0-9._~+/=-]{6,}")
_SECRET_KEY_VALUE_RE = re.compile(
	r'(?i)(["\']?(?:api_secret|password|token|secret|signature)["\']?\s*[:=]\s*["\']?)([^"\'\s,}]+)'
)


def redact_sensitive_text(text: Any, *, max_len: int = 2000) -> str | None:
	"""Scrub credentials, signatures, bearer tokens, and secrets before logging or UI display."""
	if text is None:
		return None
	cleaned = str(text)
	cleaned = _AUTH_HEADER_RE.sub(lambda m: f"{m.group(1)}: [REDACTED]", cleaned)
	cleaned = _BEARER_TOKEN_RE.sub("Bearer [REDACTED]", cleaned)
	cleaned = _SECRET_KEY_VALUE_RE.sub(lambda m: f"{m.group(1)}[REDACTED]", cleaned)
	if max_len > 3 and len(cleaned) > max_len:
		return cleaned[: max_len - 3] + "..."
	return cleaned[:max_len]


def _parse_dt(value: Any) -> datetime | None:
	if value is None:
		return None
	if isinstance(value, datetime):
		return value
	if isinstance(value, str) and value.strip():
		return datetime.fromisoformat(value.strip().replace(" ", "T"))
	return None


def _now_ts() -> datetime:
	val = now_datetime()
	if isinstance(val, datetime):
		return val.replace(microsecond=0)
	parsed = _parse_dt(val)
	return parsed.replace(microsecond=0) if parsed else datetime.utcnow().replace(microsecond=0)


def append_error_history(
	existing_json: Any,
	*,
	ts: datetime | str | None = None,
	action: str,
	prev_status: str | None = None,
	new_status: str | None = None,
	error_category: str | None = None,
	actor: str | None = None,
	summary: str | None = None,
	max_entries: int = MAX_ERROR_HISTORY_ENTRIES,
) -> str:
	"""Append a bounded redacted operational audit entry without overwriting prior failures."""
	entries: list[dict[str, Any]] = []
	if isinstance(existing_json, str) and existing_json.strip():
		try:
			loaded = json.loads(existing_json)
			if isinstance(loaded, list):
				entries = [item for item in loaded if isinstance(item, dict)]
		except Exception:
			entries = []
	elif isinstance(existing_json, list):
		entries = [item for item in existing_json if isinstance(item, dict)]

	ts_str = (
		ts.isoformat(sep=" ", timespec="seconds")
		if isinstance(ts, datetime)
		else (str(ts) if ts else _now_ts().isoformat(sep=" ", timespec="seconds"))
	)
	entry: dict[str, Any] = {
		"ts": ts_str,
		"action": str(action),
		"prev_status": prev_status,
		"new_status": new_status,
		"error_category": error_category,
		"actor": actor or "system",
		"summary": redact_sensitive_text(summary, max_len=350),
	}
	entries.append(entry)
	if len(entries) > max(1, int(max_entries)):
		entries = entries[-int(max_entries) :]
	return json.dumps(entries, separators=(",", ":"), ensure_ascii=False)


def acquire_runtime_lease(
	lock_name: str,
	owner_id: str,
	claim_token: str,
	lease_seconds: int = 90,
	*,
	now_dt: datetime | None = None,
) -> dict[str, Any]:
	"""Atomically acquire or take over an expired point-PK lease in ``jk_sync_runtime_lock``."""
	ref_now = (now_dt or _now_ts()).replace(microsecond=0)
	expiry = ref_now + timedelta(seconds=max(5, int(lease_seconds)))

	with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=20):
		frappe.db.sql(
			f"""
			INSERT IGNORE INTO {RUNTIME_LOCK_TABLE}
				(`lock_name`, `fence_version`, `updated_at`)
			VALUES (%s, 0, %s)
			""",
			(lock_name, ref_now),
		)
		row = frappe.db.sql(
			f"""
			SELECT `lock_name`, `locked_by`, `claim_token`, `lease_expires_at`, `fence_version`
			FROM {RUNTIME_LOCK_TABLE}
			WHERE `lock_name` = %s
			FOR UPDATE
			""",
			(lock_name,),
			as_dict=True,
		)[0]

		active_exp = _parse_dt(row.get("lease_expires_at"))
		if (
			row.get("claim_token")
			and active_exp is not None
			and active_exp > ref_now
			and row.get("claim_token") != claim_token
		):
			return {
				"acquired": False,
				"lock_name": lock_name,
				"existing_owner": row.get("locked_by"),
				"lease_expires_at": active_exp,
				"fence_version": int(row.get("fence_version") or 0),
			}

		expected_fv = int(row.get("fence_version") or 0)
		execute_fenced_update(
			f"""
			UPDATE {RUNTIME_LOCK_TABLE}
			SET `locked_by` = %s,
			    `claim_token` = %s,
			    `lease_expires_at` = %s,
			    `fence_version` = `fence_version` + 1,
			    `updated_at` = %s
			WHERE `lock_name` = %s
			  AND `fence_version` = %s
			""",
			(owner_id, claim_token, expiry, ref_now, lock_name, expected_fv),
			expected_rows=1,
			context=f"acquire_runtime_lease:{lock_name}",
		)
		return {
			"acquired": True,
			"lock_name": lock_name,
			"owner_id": owner_id,
			"claim_token": claim_token,
			"lease_expires_at": expiry,
			"fence_version": expected_fv + 1,
		}


def renew_runtime_lease(
	lock_name: str,
	owner_id: str,
	claim_token: str,
	expected_fence_version: int,
	lease_seconds: int = 90,
	*,
	now_dt: datetime | None = None,
) -> int:
	"""Renew an active lease only if owner, token, and fence_version still match."""
	ref_now = (now_dt or _now_ts()).replace(microsecond=0)
	expiry = ref_now + timedelta(seconds=max(5, int(lease_seconds)))

	with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=20):
		execute_fenced_update(
			f"""
			UPDATE {RUNTIME_LOCK_TABLE}
			SET `lease_expires_at` = %s,
			    `fence_version` = `fence_version` + 1,
			    `updated_at` = %s
			WHERE `lock_name` = %s
			  AND `locked_by` = %s
			  AND `claim_token` = %s
			  AND `fence_version` = %s
			""",
			(expiry, ref_now, lock_name, owner_id, claim_token, int(expected_fence_version)),
			expected_rows=1,
			context=f"renew_runtime_lease:{lock_name}",
		)
	return int(expected_fence_version) + 1


def release_runtime_lease(
	lock_name: str,
	owner_id: str,
	claim_token: str,
	expected_fence_version: int,
	*,
	now_dt: datetime | None = None,
) -> bool:
	"""Release a lease using fencing checks so stale workers cannot clear newer owners."""
	ref_now = (now_dt or _now_ts()).replace(microsecond=0)
	try:
		with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=20):
			execute_fenced_update(
				f"""
				UPDATE {RUNTIME_LOCK_TABLE}
				SET `locked_by` = NULL,
				    `claim_token` = NULL,
				    `lease_expires_at` = NULL,
				    `fence_version` = `fence_version` + 1,
				    `updated_at` = %s
				WHERE `lock_name` = %s
				  AND `locked_by` = %s
				  AND `claim_token` = %s
				  AND `fence_version` = %s
				""",
				(ref_now, lock_name, owner_id, claim_token, int(expected_fence_version)),
				expected_rows=1,
				context=f"release_runtime_lease:{lock_name}",
			)
		return True
	except FencingLostError:
		return False


def is_runtime_lease_active(lock_name: str, *, now_dt: datetime | None = None) -> bool:
	"""Non-locking point read to check if a runtime lease is currently held and unexpired."""
	ref_now = (now_dt or _now_ts()).replace(microsecond=0)
	rows = frappe.db.sql(
		f"""
		SELECT `claim_token`, `lease_expires_at`
		FROM {RUNTIME_LOCK_TABLE}
		WHERE `lock_name` = %s
		LIMIT 1
		""",
		(lock_name,),
		as_dict=True,
	)
	if not rows or not rows[0].get("claim_token"):
		return False
	exp = _parse_dt(rows[0].get("lease_expires_at"))
	return exp is not None and exp > ref_now


def record_runtime_marker(
	marker_name: str,
	detail: str | None = None,
	*,
	now_dt: datetime | None = None,
) -> None:
	"""Upsert a compact operational timestamp/summary marker without adding extra tables."""
	ref_now = (now_dt or _now_ts()).replace(microsecond=0)
	safe_detail = (redact_sensitive_text(detail, max_len=150) or "") if detail else None
	frappe.db.sql(
		f"""
		INSERT INTO {RUNTIME_LOCK_TABLE}
			(`lock_name`, `locked_by`, `claim_token`, `lease_expires_at`, `fence_version`, `updated_at`)
		VALUES (%s, %s, NULL, NULL, 1, %s)
		ON DUPLICATE KEY UPDATE
			`locked_by` = VALUES(`locked_by`),
			`fence_version` = `fence_version` + 1,
			`updated_at` = VALUES(`updated_at`)
		""",
		(marker_name, safe_detail, ref_now),
	)


def get_runtime_marker(marker_name: str) -> dict[str, Any] | None:
	rows = frappe.db.sql(
		f"""
		SELECT `lock_name`, `locked_by` AS `detail`, `updated_at`
		FROM {RUNTIME_LOCK_TABLE}
		WHERE `lock_name` = %s
		LIMIT 1
		""",
		(marker_name,),
		as_dict=True,
	)
	return rows[0] if rows else None
