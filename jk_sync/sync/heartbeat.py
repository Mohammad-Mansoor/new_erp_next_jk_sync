"""Live Redis + durable MariaDB worker heartbeats, queue consumption checks, and metric rollups.

Design guarantees:
- Zero synchronization DB locks: heartbeats and metric rollups never run inside L1-L10 sync
  transactions and never block ``strict_sync_transaction`` callers.
- Thread safety: background periodic heartbeat threads emit strictly to Redis (never sharing
  PyMySQL connections across threads), while main worker threads persist durable state snapshots
  to ``jk_sync_worker_heartbeat`` cleanly at phase boundaries.
- Live RQ + Redis + Queue lag correlation: detects offline workers, stale heartbeats, workers
  alive in OS/DB while unable to reach Redis, workers idle while ready queue backlog stagnates,
  stuck long-running jobs, and repeatedly failing workers.
"""

from __future__ import annotations

import json
import os
import socket
import threading
import time
import uuid
from datetime import datetime, timedelta
from typing import Any

import frappe
from frappe.utils import cint, convert_utc_to_system_timezone, now_datetime

from jk_sync.sync.runtime_locks import redact_sensitive_text

HEARTBEAT_TABLE = "`jk_sync_worker_heartbeat`"
METRICS_BUCKET_TABLE = "`jk_sync_metrics_bucket`"
REDIS_HB_PREFIX = "jk_sync:hb:"
DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 5
DEFAULT_HEARTBEAT_TIMEOUT_SECONDS = 180
DEFAULT_STALE_WARNING_SECONDS = 60
DEFAULT_LONG_JOB_THRESHOLD_SECONDS = 120
DEFAULT_QUEUE_STALL_AGE_SECONDS = 120
DEFAULT_CRON_MIN_TIMEOUT_SECONDS = 150
DEFAULT_DEAD_WORKER_PRUNE_SECONDS = 900
CRON_WORKER_TYPES = frozenset(
	{"OUTBOX_SENDER", "STATUS_POLLER", "MASTER_POLLER", "STAGE2_FALLBACK", "STAGE3_FALLBACK"}
)

_PROCESS_STARTED_UTC = datetime.utcnow().replace(microsecond=0)
_INMEM_STATS_LOCK = threading.Lock()
_INMEM_WORKER_STATS: dict[str, dict[str, Any]] = {}


def _now_dt() -> datetime:
	try:
		val = now_datetime()
		if isinstance(val, datetime):
			return val.replace(microsecond=0)
		if isinstance(val, str) and val.strip():
			return datetime.fromisoformat(val.strip().replace(" ", "T")).replace(microsecond=0)
	except Exception:
		pass
	return datetime.utcnow().replace(microsecond=0)


def _utc_to_site_dt(val: Any) -> datetime | None:
	"""Convert a UTC datetime/ISO string (such as RQ worker heartbeats) into naive site-timezone datetime."""
	if val is None or val == "":
		return None
	dt_utc: datetime | None = None
	if isinstance(val, datetime):
		dt_utc = val
	elif isinstance(val, str) and val.strip():
		try:
			dt_utc = datetime.fromisoformat(val.strip().replace("Z", "+00:00").replace(" ", "T"))
		except Exception:
			return None
	if dt_utc is None:
		return None
	try:
		converted = convert_utc_to_system_timezone(dt_utc)
		return converted.replace(tzinfo=None, microsecond=0)
	except Exception:
		return dt_utc.replace(tzinfo=None, microsecond=0)


def _get_process_started_at() -> datetime:
	return _utc_to_site_dt(_PROCESS_STARTED_UTC) or _PROCESS_STARTED_UTC


def resolve_rq_worker_heartbeat_id(
	worker_type: str,
	queue_name: str,
	*,
	explicit_worker_id: str | None = None,
) -> str:
	"""Return a stable heartbeat worker_id across RQ forked child PIDs and cron runs."""
	if explicit_worker_id:
		return str(explicit_worker_id)

	node = socket.gethostname() or "localhost"
	if str(worker_type or "").upper() in CRON_WORKER_TYPES:
		return f"{node}:{queue_name}:{worker_type}"

	try:
		from rq import get_current_job

		cur_job = get_current_job()
		if cur_job is not None:
			from frappe.utils.background_jobs import get_workers

			my_pids = {os.getpid(), os.getppid()}
			for rw in get_workers() or []:
				rw_pid = cint(getattr(rw, "pid", 0))
				if rw_pid and rw_pid in my_pids:
					return f"rq:{getattr(rw, 'name', 'unknown')}"
	except Exception:
		pass

	return f"{node}:{queue_name}:{worker_type}"


def _coerce_dt(val: Any) -> datetime | None:
	if val is None:
		return None
	if isinstance(val, datetime):
		if val.tzinfo is not None:
			return _utc_to_site_dt(val)
		return val.replace(microsecond=0)
	if isinstance(val, str) and val.strip():
		text = val.strip()
		if text.endswith("Z") or ("+" in text[10:]):
			return _utc_to_site_dt(text)
		try:
			return datetime.fromisoformat(text.replace(" ", "T")).replace(tzinfo=None, microsecond=0)
		except Exception:
			return None
	return None


def _iso(val: Any) -> str | None:
	dt = _coerce_dt(val)
	return dt.strftime("%Y-%m-%d %H:%M:%S") if dt else None


def get_worker_version() -> str:
	return str(getattr(frappe.get_module("jk_sync"), "__version__", None) or "2.0.0")


def get_monitoring_thresholds() -> dict[str, int]:
	"""Load configurable heartbeat and alert thresholds from Branch Sync Config / site config."""
	cfg: dict[str, Any] = {}
	try:
		cfg = frappe.db.get_singles_dict("Branch Sync Config") or {}
	except Exception:
		cfg = {}

	def _int_val(field: str, default: int, minimum: int = 1) -> int:
		raw = cfg.get(field)
		if raw in (None, "") and hasattr(frappe, "conf"):
			raw = getattr(frappe, "conf", {}).get(f"jk_sync_{field}")
		val = cint(raw) if raw not in (None, "") else default
		return max(minimum, val if val > 0 else default)

	timeout_s = _int_val("heartbeat_timeout_seconds", DEFAULT_HEARTBEAT_TIMEOUT_SECONDS, minimum=15)
	interval_s = _int_val("heartbeat_interval_seconds", DEFAULT_HEARTBEAT_INTERVAL_SECONDS, minimum=1)
	long_job_s = _int_val(
		"long_running_job_threshold_seconds", DEFAULT_LONG_JOB_THRESHOLD_SECONDS, minimum=10
	)
	stale_warn_s = min(max(interval_s * 3, DEFAULT_STALE_WARNING_SECONDS), max(10, timeout_s // 2))
	return {
		"heartbeat_interval_seconds": interval_s,
		"heartbeat_timeout_seconds": timeout_s,
		"stale_warning_seconds": stale_warn_s,
		"long_running_job_threshold_seconds": long_job_s,
		"queue_stall_age_seconds": DEFAULT_QUEUE_STALL_AGE_SECONDS,
	}


def _get_redis_client():
	try:
		from frappe.utils.background_jobs import get_redis_conn

		conn = get_redis_conn()
		return conn
	except Exception:
		return None


def check_redis_and_db_health() -> dict[str, Any]:
	"""Probe live Redis queue connectivity and MariaDB query responsiveness."""
	redis_ok = False
	redis_err = None
	redis_ms = None
	try:
		t0 = time.monotonic()
		conn = _get_redis_client()
		if conn is not None:
			redis_ok = bool(conn.ping())
			redis_ms = round((time.monotonic() - t0) * 1000.0, 2)
		else:
			redis_err = "Redis connection unavailable"
	except Exception as exc:
		redis_ok = False
		redis_err = redact_sensitive_text(str(exc), max_len=240)

	db_ok = False
	db_err = None
	db_ms = None
	try:
		t1 = time.monotonic()
		frappe.db.sql("SELECT 1")
		db_ok = True
		db_ms = round((time.monotonic() - t1) * 1000.0, 2)
	except Exception as exc:
		db_ok = False
		db_err = redact_sensitive_text(str(exc), max_len=240)

	return {
		"redis_ok": redis_ok,
		"redis_error": redis_err,
		"redis_latency_ms": redis_ms,
		"db_ok": db_ok,
		"db_error": db_err,
		"db_latency_ms": db_ms,
	}


def _redis_hb_key(worker_id: str) -> str:
	return f"{REDIS_HB_PREFIX}{worker_id}"


def _write_heartbeat_to_redis(payload: dict[str, Any], ttl_seconds: int = 600) -> bool:
	try:
		conn = _get_redis_client()
		if conn is None:
			return False
		key = _redis_hb_key(str(payload["worker_id"]))
		conn.setex(key, max(60, int(ttl_seconds)), json.dumps(payload, default=str))
		return True
	except Exception:
		return False


def _delete_redis_heartbeat(worker_id: str) -> bool:
	try:
		conn = _get_redis_client()
		if conn is None:
			return False
		conn.delete(_redis_hb_key(str(worker_id)))
		return True
	except Exception:
		return False


def _upsert_heartbeat_row(payload: dict[str, Any]) -> bool:
	"""Persist heartbeat snapshot cleanly without holding any sync locks."""
	try:
		if not frappe.db.sql(
			"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'jk_sync_worker_heartbeat'"
		):
			return False

		extra_str = None
		if payload.get("extra"):
			extra_str = json.dumps(payload["extra"], separators=(",", ":"), default=str)[:4000]

		frappe.db.sql(
			f"""
			INSERT INTO {HEARTBEAT_TABLE} (
				`worker_id`, `worker_type`, `queue_name`, `node_name`, `pid`, `role`, `state`,
				`started_at`, `last_heartbeat_at`, `current_job_id`, `current_event_id`,
				`current_job_started_at`, `last_completed_job`, `last_completed_at`,
				`success_count`, `failure_count`, `last_error`, `last_error_at`,
				`redis_ok`, `db_ok`, `worker_version`, `extra_json`
			) VALUES (
				%s, %s, %s, %s, %s, %s, %s,
				%s, %s, %s, %s,
				%s, %s, %s,
				%s, %s, %s, %s,
				%s, %s, %s, %s
			)
			ON DUPLICATE KEY UPDATE
				`worker_type` = VALUES(`worker_type`),
				`queue_name` = VALUES(`queue_name`),
				`node_name` = VALUES(`node_name`),
				`pid` = VALUES(`pid`),
				`role` = VALUES(`role`),
				`state` = VALUES(`state`),
				`started_at` = COALESCE(`started_at`, VALUES(`started_at`)),
				`last_heartbeat_at` = VALUES(`last_heartbeat_at`),
				`current_job_id` = VALUES(`current_job_id`),
				`current_event_id` = VALUES(`current_event_id`),
				`current_job_started_at` = VALUES(`current_job_started_at`),
				`last_completed_job` = COALESCE(VALUES(`last_completed_job`), `last_completed_job`),
				`last_completed_at` = COALESCE(VALUES(`last_completed_at`), `last_completed_at`),
				`success_count` = GREATEST(`success_count`, VALUES(`success_count`)),
				`failure_count` = GREATEST(`failure_count`, VALUES(`failure_count`)),
				`last_error` = COALESCE(VALUES(`last_error`), `last_error`),
				`last_error_at` = COALESCE(VALUES(`last_error_at`), `last_error_at`),
				`redis_ok` = VALUES(`redis_ok`),
				`db_ok` = VALUES(`db_ok`),
				`worker_version` = VALUES(`worker_version`),
				`extra_json` = COALESCE(VALUES(`extra_json`), `extra_json`)
			""",
			(
				str(payload["worker_id"])[:160],
				str(payload["worker_type"])[:48],
				str(payload["queue_name"])[:64],
				str(payload["node_name"])[:140],
				int(payload["pid"]) if payload.get("pid") is not None else None,
				str(payload["role"])[:16],
				str(payload.get("state") or "IDLE")[:24],
				_coerce_dt(payload.get("started_at")),
				_coerce_dt(payload.get("last_heartbeat_at")) or _now_dt(),
				(str(payload["current_job_id"])[:140] if payload.get("current_job_id") else None),
				(str(payload["current_event_id"])[:140] if payload.get("current_event_id") else None),
				_coerce_dt(payload.get("current_job_started_at")),
				(str(payload["last_completed_job"])[:140] if payload.get("last_completed_job") else None),
				_coerce_dt(payload.get("last_completed_at")),
				int(payload.get("success_count") or 0),
				int(payload.get("failure_count") or 0),
				redact_sensitive_text(payload.get("last_error"), max_len=1000) if payload.get("last_error") else None,
				_coerce_dt(payload.get("last_error_at")),
				1 if payload.get("redis_ok", True) else 0,
				1 if payload.get("db_ok", True) else 0,
				(str(payload.get("worker_version") or get_worker_version())[:32]),
				extra_str,
			),
		)
		frappe.db.commit()
		return True
	except Exception:
		try:
			frappe.db.rollback()
		except Exception:
			pass
		return False


def emit_worker_heartbeat(
	*,
	worker_id: str,
	worker_type: str,
	queue_name: str,
	role: str,
	state: str = "IDLE",
	pid: int | None = None,
	node_name: str | None = None,
	started_at: datetime | None = None,
	last_heartbeat_at: datetime | None = None,
	current_job_id: str | None = None,
	current_event_id: str | None = None,
	current_job_started_at: datetime | None = None,
	last_completed_job: str | None = None,
	last_completed_at: datetime | None = None,
	success_count: int = 0,
	failure_count: int = 0,
	last_error: str | None = None,
	last_error_at: datetime | None = None,
	redis_ok: bool | None = None,
	db_ok: bool | None = None,
	extra: dict[str, Any] | None = None,
	persist_db: bool = True,
	redis_ttl_seconds: int = 600,
) -> dict[str, Any]:
	"""Emit one structured worker heartbeat to Redis and optionally MariaDB."""
	now_ts = _coerce_dt(last_heartbeat_at) or _now_dt()
	resolved_node = (node_name or socket.gethostname() or "unknown")[:140]
	resolved_pid = os.getpid() if pid is None else int(pid)

	if redis_ok is None:
		try:
			conn = _get_redis_client()
			redis_ok = bool(conn is not None and conn.ping())
		except Exception:
			redis_ok = False
	if db_ok is None and persist_db:
		try:
			frappe.db.sql("SELECT 1")
			db_ok = True
		except Exception:
			db_ok = False
	elif db_ok is None:
		db_ok = True

	payload = {
		"worker_id": worker_id,
		"worker_type": worker_type,
		"queue_name": queue_name,
		"node_name": resolved_node,
		"pid": resolved_pid,
		"role": role,
		"state": state,
		"started_at": _iso(started_at or _get_process_started_at()),
		"last_heartbeat_at": _iso(now_ts),
		"current_job_id": current_job_id,
		"current_event_id": current_event_id,
		"current_job_started_at": _iso(current_job_started_at),
		"last_completed_job": last_completed_job,
		"last_completed_at": _iso(last_completed_at),
		"success_count": int(success_count),
		"failure_count": int(failure_count),
		"last_error": redact_sensitive_text(last_error, max_len=1000) if last_error else None,
		"last_error_at": _iso(last_error_at),
		"redis_ok": bool(redis_ok),
		"db_ok": bool(db_ok),
		"worker_version": get_worker_version(),
		"extra": extra or {},
	}
	_write_heartbeat_to_redis(payload, ttl_seconds=redis_ttl_seconds)
	if persist_db:
		_upsert_heartbeat_row(payload)
	return payload


class WorkerHeartbeatSession:
	"""Scoped worker heartbeat emitter with Redis background pulse + boundary DB snapshots."""

	def __init__(
		self,
		*,
		worker_type: str,
		queue_name: str,
		role: str,
		worker_id: str | None = None,
		interval_seconds: float | None = None,
		job_id: str | None = None,
		persist_db: bool = True,
	) -> None:
		node = socket.gethostname() or "localhost"
		pid = os.getpid()
		self.worker_id = resolve_rq_worker_heartbeat_id(
			worker_type,
			queue_name,
			explicit_worker_id=worker_id,
		)
		self.worker_type = worker_type
		self.queue_name = queue_name
		self.role = role
		self.node_name = node
		self.pid = pid
		self.persist_db = persist_db
		self.job_id = job_id

		thresholds = get_monitoring_thresholds()
		self.interval_seconds = max(
			1.0,
			float(interval_seconds if interval_seconds is not None else thresholds["heartbeat_interval_seconds"]),
		)
		self.ttl_seconds = max(120, int(thresholds["heartbeat_timeout_seconds"]) * 3)

		with _INMEM_STATS_LOCK:
			stats = _INMEM_WORKER_STATS.setdefault(
				self.worker_id,
				{
					"started_at": _now_dt(),
					"success_count": 0,
					"failure_count": 0,
					"last_completed_job": None,
					"last_completed_at": None,
					"last_error": None,
					"last_error_at": None,
				},
			)
			self._stats = stats

		self._state_lock = threading.Lock()
		self._state = "BUSY"
		self._current_job_id = job_id
		self._current_event_id: str | None = None
		self._current_job_started_at: datetime | None = _now_dt()
		self._extra: dict[str, Any] = {}
		self._stop_event = threading.Event()
		self._thread: threading.Thread | None = None

	def __enter__(self) -> "WorkerHeartbeatSession":
		self._emit_sync(persist_db=self.persist_db)
		self._stop_event.clear()
		self._thread = threading.Thread(
			target=self._pulse_loop,
			name=f"jk-hb-{self.worker_type}-{self.pid}",
			daemon=True,
		)
		self._thread.start()
		return self

	def __exit__(self, exc_type: Any, exc: BaseException | None, tb: Any) -> None:
		self._stop_event.set()
		if self._thread is not None and self._thread.is_alive():
			self._thread.join(timeout=1.5)
		if exc is not None:
			self.record_failure(self._current_job_id or self._current_event_id, str(exc), persist_db=False)
		with self._state_lock:
			self._state = "IDLE"
			self._current_job_id = None
			self._current_event_id = None
			self._current_job_started_at = None
		self._emit_sync(persist_db=self.persist_db)

	def _pulse_loop(self) -> None:
		while not self._stop_event.wait(self.interval_seconds):
			# Background thread writes strictly to Redis (never shares frappe.db across threads)
			self._emit_sync(persist_db=False)

	def _emit_sync(self, *, persist_db: bool) -> None:
		with self._state_lock:
			state = self._state
			cur_job = self._current_job_id
			cur_ev = self._current_event_id
			cur_started = self._current_job_started_at
			extra = dict(self._extra)
		with _INMEM_STATS_LOCK:
			started_at = self._stats["started_at"]
			succ = self._stats["success_count"]
			fail = self._stats["failure_count"]
			last_done = self._stats["last_completed_job"]
			last_done_at = self._stats["last_completed_at"]
			last_err = self._stats["last_error"]
			last_err_at = self._stats["last_error_at"]

		emit_worker_heartbeat(
			worker_id=self.worker_id,
			worker_type=self.worker_type,
			queue_name=self.queue_name,
			role=self.role,
			state=state,
			pid=self.pid,
			node_name=self.node_name,
			started_at=started_at,
			current_job_id=cur_job,
			current_event_id=cur_ev,
			current_job_started_at=cur_started,
			last_completed_job=last_done,
			last_completed_at=last_done_at,
			success_count=succ,
			failure_count=fail,
			last_error=last_err,
			last_error_at=last_err_at,
			extra=extra,
			persist_db=persist_db,
			redis_ttl_seconds=self.ttl_seconds,
		)

	def set_busy(
		self,
		*,
		job_id: str | None = None,
		event_id: str | None = None,
		extra: dict[str, Any] | None = None,
		persist_db: bool = False,
	) -> None:
		with self._state_lock:
			self._state = "BUSY"
			if job_id is not None:
				self._current_job_id = job_id
			self._current_event_id = event_id
			self._current_job_started_at = _now_dt()
			if extra:
				self._extra.update(extra)
		self._emit_sync(persist_db=persist_db)

	def record_success(
		self,
		completed_ref: str | None = None,
		*,
		count: int = 1,
		extra: dict[str, Any] | None = None,
	) -> None:
		now_ts = _now_dt()
		with _INMEM_STATS_LOCK:
			self._stats["success_count"] += max(1, int(count))
			if completed_ref:
				self._stats["last_completed_job"] = str(completed_ref)[:140]
			self._stats["last_completed_at"] = now_ts
		if extra:
			with self._state_lock:
				self._extra.update(extra)

	def record_failure(
		self,
		failed_ref: str | None = None,
		error_summary: str | None = None,
		*,
		count: int = 1,
		persist_db: bool = False,
	) -> None:
		now_ts = _now_dt()
		with _INMEM_STATS_LOCK:
			self._stats["failure_count"] += max(1, int(count))
			self._stats["last_error"] = redact_sensitive_text(
				error_summary or f"Job failed ({failed_ref or 'unknown'})", max_len=1000
			)
			self._stats["last_error_at"] = now_ts
		if persist_db:
			self._emit_sync(persist_db=True)


def record_metric_bucket(
	*,
	role: str,
	branch_id: str = "ALL",
	event_type: str = "ALL",
	accepted: int = 0,
	rejected: int = 0,
	processed: int = 0,
	failed: int = 0,
	retried: int = 0,
	dead_letter: int = 0,
	blocked: int = 0,
	duration_ms_samples: list[int] | tuple[int, ...] = (),
	error_categories: dict[str, int] | None = None,
	bucket_dt: datetime | None = None,
) -> bool:
	"""Atomically increment 1-minute durable metric rollups in jk_sync_metrics_bucket."""
	try:
		if not frappe.db.sql(
			"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'jk_sync_metrics_bucket'"
		):
			return False

		ts = (_coerce_dt(bucket_dt) or _now_dt()).replace(second=0, microsecond=0)
		br = (str(branch_id or "ALL").strip() or "ALL")[:140]
		et = (str(event_type or "ALL").strip() or "ALL")[:64]
		rl = str(role or "CLOUD").upper()[:16]

		samples = [max(0, int(x)) for x in (duration_ms_samples or ()) if x is not None]
		d_sum = sum(samples)
		d_cnt = len(samples)
		d_max = max(samples) if samples else 0

		err_json_val = None
		if error_categories:
			# Load and merge only when errors occurred to keep hot success path zero-SELECT
			existing = frappe.db.sql(
				f"SELECT `error_categories_json` FROM {METRICS_BUCKET_TABLE} "
				"WHERE `bucket_start`=%s AND `role`=%s AND `branch_id`=%s AND `event_type`=%s LIMIT 1",
				(ts, rl, br, et),
			)
			merged: dict[str, int] = {}
			if existing and existing[0] and existing[0][0]:
				try:
					loaded = json.loads(existing[0][0])
					if isinstance(loaded, dict):
						merged = {str(k): int(v) for k, v in loaded.items()}
				except Exception:
					merged = {}
			for k, v in error_categories.items():
				if k and int(v or 0) > 0:
					merged[str(k)] = int(merged.get(str(k), 0)) + int(v)
			err_json_val = json.dumps(merged, separators=(",", ":"))[:4000] if merged else None

		frappe.db.sql(
			f"""
			INSERT INTO {METRICS_BUCKET_TABLE} (
				`bucket_start`, `role`, `branch_id`, `event_type`,
				`accepted_count`, `rejected_count`, `processed_count`, `failed_count`,
				`retried_count`, `dead_letter_count`, `blocked_count`,
				`duration_sum_ms`, `duration_count`, `duration_max_ms`, `error_categories_json`
			) VALUES (
				%s, %s, %s, %s,
				%s, %s, %s, %s,
				%s, %s, %s,
				%s, %s, %s, %s
			)
			ON DUPLICATE KEY UPDATE
				`accepted_count` = `accepted_count` + VALUES(`accepted_count`),
				`rejected_count` = `rejected_count` + VALUES(`rejected_count`),
				`processed_count` = `processed_count` + VALUES(`processed_count`),
				`failed_count` = `failed_count` + VALUES(`failed_count`),
				`retried_count` = `retried_count` + VALUES(`retried_count`),
				`dead_letter_count` = `dead_letter_count` + VALUES(`dead_letter_count`),
				`blocked_count` = `blocked_count` + VALUES(`blocked_count`),
				`duration_sum_ms` = `duration_sum_ms` + VALUES(`duration_sum_ms`),
				`duration_count` = `duration_count` + VALUES(`duration_count`),
				`duration_max_ms` = GREATEST(`duration_max_ms`, VALUES(`duration_max_ms`)),
				`error_categories_json` = COALESCE(VALUES(`error_categories_json`), `error_categories_json`)
			""",
			(
				ts,
				rl,
				br,
				et,
				int(accepted),
				int(rejected),
				int(processed),
				int(failed),
				int(retried),
				int(dead_letter),
				int(blocked),
				int(d_sum),
				int(d_cnt),
				int(d_max),
				err_json_val,
			),
		)
		frappe.db.commit()
		return True
	except Exception:
		try:
			frappe.db.rollback()
		except Exception:
			pass
		return False


def _read_live_rq_workers() -> tuple[list[dict[str, Any]], bool]:
	"""Inspect live RQ workers from Redis without touching sync DB tables."""
	try:
		from frappe.utils.background_jobs import get_workers

		workers = get_workers()
		items: list[dict[str, Any]] = []
		for w in workers:
			qnames = [str(getattr(q, "name", q)).split(":")[-1] for q in (getattr(w, "queues", None) or [])]
			state_raw = w.get_state() if hasattr(w, "get_state") else getattr(w, "state", "idle")
			state_norm = "BUSY" if str(state_raw).lower() == "busy" else "IDLE"
			cur_job_id = None
			cur_job_started = None
			try:
				cj = w.get_current_job()
				if cj is not None:
					cur_job_id = str(getattr(cj, "id", cj))
					cur_job_started = getattr(cj, "started_at", None)
			except Exception:
				pass
			items.append(
				{
					"worker_id": f"rq:{getattr(w, 'name', 'unknown')}",
					"rq_worker_name": str(getattr(w, "name", "unknown")),
					"worker_type": (
						"STAGE2_RQ"
						if "jk_sync_stage2" in qnames
						else ("STAGE3_RQ" if "jk_sync_stage3" in qnames else "GENERAL_RQ")
					),
					"queue_name": ",".join(qnames) or "default",
					"queues": qnames,
					"node_name": str(getattr(w, "hostname", None) or socket.gethostname()),
					"pid": cint(getattr(w, "pid", 0)) or None,
					"started_at": _iso(_utc_to_site_dt(getattr(w, "birth_date", None))),
					"last_heartbeat_at": _iso(_utc_to_site_dt(getattr(w, "last_heartbeat", None))) or _iso(_now_dt()),
					"state": state_norm,
					"current_job_id": cur_job_id,
					"current_event_id": None,
					"current_job_started_at": _iso(_utc_to_site_dt(cur_job_started)),
					"last_completed_job": None,
					"last_completed_at": None,
					"success_count": cint(getattr(w, "successful_job_count", 0)),
					"failure_count": cint(getattr(w, "failed_job_count", 0)),
					"last_error": None,
					"last_error_at": None,
					"redis_ok": True,
					"db_ok": True,
					"worker_version": get_worker_version(),
					"source": "RQ_REDIS",
				}
			)
		return items, True
	except Exception:
		return [], False


def _read_redis_heartbeats() -> dict[str, dict[str, Any]]:
	out: dict[str, dict[str, Any]] = {}
	try:
		conn = _get_redis_client()
		if conn is None:
			return out
		for key in conn.scan_iter(match=f"{REDIS_HB_PREFIX}*", count=200):
			raw = conn.get(key)
			if not raw:
				continue
			try:
				data = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
				if isinstance(data, dict) and data.get("worker_id"):
					out[str(data["worker_id"])] = data
			except Exception:
				continue
	except Exception:
		pass
	return out


def _read_db_heartbeats(role: str | None = None) -> dict[str, dict[str, Any]]:
	out: dict[str, dict[str, Any]] = {}
	try:
		if not frappe.db.sql(
			"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'jk_sync_worker_heartbeat'"
		):
			return out
		where_sql = "WHERE `role` = %s" if role else ""
		params = (role,) if role else ()
		rows = frappe.db.sql(
			f"""
			SELECT `worker_id`, `worker_type`, `queue_name`, `node_name`, `pid`, `role`, `state`,
			       `started_at`, `last_heartbeat_at`, `current_job_id`, `current_event_id`,
			       `current_job_started_at`, `last_completed_job`, `last_completed_at`,
			       `success_count`, `failure_count`, `last_error`, `last_error_at`,
			       `redis_ok`, `db_ok`, `worker_version`, `extra_json`
			FROM {HEARTBEAT_TABLE}
			{where_sql}
			ORDER BY `last_heartbeat_at` DESC
			LIMIT 200
			""",
			params,
			as_dict=True,
		)
		for r in rows:
			extra = {}
			if r.get("extra_json"):
				try:
					extra = json.loads(r["extra_json"])
				except Exception:
					extra = {}
			out[str(r["worker_id"])] = {
				"worker_id": r["worker_id"],
				"worker_type": r["worker_type"],
				"queue_name": r["queue_name"],
				"node_name": r["node_name"],
				"pid": r.get("pid"),
				"role": r.get("role"),
				"state": r.get("state") or "IDLE",
				"started_at": _iso(r.get("started_at")),
				"last_heartbeat_at": _iso(r.get("last_heartbeat_at")),
				"current_job_id": r.get("current_job_id"),
				"current_event_id": r.get("current_event_id"),
				"current_job_started_at": _iso(r.get("current_job_started_at")),
				"last_completed_job": r.get("last_completed_job"),
				"last_completed_at": _iso(r.get("last_completed_at")),
				"success_count": int(r.get("success_count") or 0),
				"failure_count": int(r.get("failure_count") or 0),
				"last_error": r.get("last_error"),
				"last_error_at": _iso(r.get("last_error_at")),
				"redis_ok": bool(cint(r.get("redis_ok", 1))),
				"db_ok": bool(cint(r.get("db_ok", 1))),
				"worker_version": r.get("worker_version") or get_worker_version(),
				"extra": extra,
				"source": "DB",
			}
	except Exception:
		pass
	return out


def inspect_worker_health(
	role: str,
	*,
	rq_queue_depths: dict[str, int | None] | None = None,
	queue_stall_flags: dict[str, bool] | None = None,
	now_dt: datetime | None = None,
) -> dict[str, Any]:
	"""Merge live RQ, Redis HB, and DB HB registries into authoritative worker health diagnostics."""
	ref_now = _coerce_dt(now_dt) or _now_dt()
	thresholds = get_monitoring_thresholds()
	timeout_s = thresholds["heartbeat_timeout_seconds"]
	stale_s = thresholds["stale_warning_seconds"]
	long_job_s = thresholds["long_running_job_threshold_seconds"]

	infra = check_redis_and_db_health()
	rq_workers, rq_ok = _read_live_rq_workers()
	redis_hbs = _read_redis_heartbeats()
	db_hbs = _read_db_heartbeats(role=role)

	merged: dict[str, dict[str, Any]] = {}
	for wid, row in db_hbs.items():
		merged[wid] = dict(row)

	for wid, rrow in redis_hbs.items():
		if str(rrow.get("role") or role).upper() != role.upper():
			continue
		existing = merged.get(wid, {})
		ex_dt = _coerce_dt(existing.get("last_heartbeat_at"))
		r_dt = _coerce_dt(rrow.get("last_heartbeat_at"))
		if not existing or (r_dt and (ex_dt is None or r_dt >= ex_dt)):
			item = dict(existing)
			item.update(rrow)
			item["source"] = "REDIS+DB" if wid in db_hbs else "REDIS"
			merged[wid] = item

	# Merge live RQ workers (filtered appropriately by role queues)
	allowed_rq_queues = (
		{"jk_sync_stage2", "jk_sync_stage3", "default", "short", "long"}
		if role.upper() == "CLOUD"
		else {"default", "short", "long"}
	)
	for rw in rq_workers:
		r_queues = set(rw.get("queues") or [])
		if not (r_queues & allowed_rq_queues):
			continue
		# Match by exact rq:<name> worker_id first, then fallback to same pid+queue
		matched_wid = rw["worker_id"] if rw["worker_id"] in merged else None
		if matched_wid is None:
			pid_val = rw.get("pid")
			if pid_val is not None:
				for wid, ex in merged.items():
					if ex.get("pid") == pid_val and ex.get("queue_name") in r_queues:
						matched_wid = wid
						break
		if matched_wid:
			ex = merged[matched_wid]
			# Preserve live RQ state/job/heartbeat if newer
			ex["rq_worker_name"] = rw["rq_worker_name"]
			ex["pid"] = rw.get("pid") or ex.get("pid")
			ex["success_count"] = max(int(ex.get("success_count") or 0), int(rw.get("success_count") or 0))
			ex["failure_count"] = max(int(ex.get("failure_count") or 0), int(rw.get("failure_count") or 0))
			if rw.get("state") == "BUSY" and ex.get("state") != "BUSY":
				ex["state"] = "BUSY"
				ex["current_job_id"] = rw.get("current_job_id") or ex.get("current_job_id")
				ex["current_job_started_at"] = rw.get("current_job_started_at") or ex.get("current_job_started_at")
			r_dt = _coerce_dt(rw.get("last_heartbeat_at"))
			ex_dt = _coerce_dt(ex.get("last_heartbeat_at"))
			if r_dt and (ex_dt is None or r_dt > ex_dt):
				ex["last_heartbeat_at"] = rw["last_heartbeat_at"]
		else:
			rw_copy = dict(rw)
			rw_copy["role"] = role.upper()
			merged[rw_copy["worker_id"]] = rw_copy

	evaluated: list[dict[str, Any]] = []
	summary = {
		"total": 0,
		"online": 0,
		"offline": 0,
		"healthy": 0,
		"unhealthy": 0,
		"stale": 0,
		"busy": 0,
		"idle": 0,
		"stuck": 0,
		"repeatedly_failing": 0,
		"unable_to_consume": 0,
	}

	stall_map = queue_stall_flags or {}
	for wid, raw in sorted(merged.items()):
		hb_dt = _coerce_dt(raw.get("last_heartbeat_at"))
		hb_age = max(0, int((ref_now - hb_dt).total_seconds())) if hb_dt else None
		started_dt = _coerce_dt(raw.get("started_at"))
		uptime_s = max(0, int((ref_now - started_dt).total_seconds())) if started_dt else None
		job_start_dt = _coerce_dt(raw.get("current_job_started_at"))
		job_dur_s = (
			max(0, int((ref_now - job_start_dt).total_seconds()))
			if (job_start_dt and str(raw.get("state") or "").upper() == "BUSY")
			else None
		)

		wtype = str(raw.get("worker_type") or "").upper()
		w_timeout_s = max(timeout_s, DEFAULT_CRON_MIN_TIMEOUT_SECONDS) if wtype in CRON_WORKER_TYPES else timeout_s
		w_stale_s = max(stale_s, 90) if wtype in CRON_WORKER_TYPES else stale_s
		is_offline = hb_age is None or hb_age > w_timeout_s
		is_stale = (not is_offline) and (hb_age is not None and hb_age > w_stale_s)
		redis_reachable = bool(raw.get("redis_ok", True)) and infra["redis_ok"]
		db_reachable = bool(raw.get("db_ok", True)) and infra["db_ok"]
		is_stuck_job = job_dur_s is not None and job_dur_s > long_job_s

		succ = int(raw.get("success_count") or 0)
		fail = int(raw.get("failure_count") or 0)
		is_failing_rep = (fail >= 3 and succ == 0) or (fail >= 5 and fail > succ)

		qname = str(raw.get("queue_name") or "")
		activity_raw = str(raw.get("state") or "IDLE").upper()
		if is_offline:
			activity_state = "OFFLINE"
		elif is_stuck_job:
			activity_state = "STUCK"
		elif activity_raw == "BUSY":
			activity_state = "BUSY"
		elif activity_raw == "ERROR":
			activity_state = "ERROR"
		else:
			activity_state = "IDLE"

		unable_to_consume = (not is_offline) and activity_state == "IDLE" and any(
			bool(stall_map.get(q)) for q in qname.split(",") if q
		)

		issues: list[str] = []
		if is_offline:
			issues.append("HEARTBEAT_TIMEOUT")
		if is_stale:
			issues.append("STALE_HEARTBEAT")
		if not redis_reachable:
			issues.append("REDIS_UNREACHABLE")
		if not db_reachable:
			issues.append("DB_UNREACHABLE")
		if unable_to_consume:
			issues.append("UNABLE_TO_CONSUME_QUEUE")
		if is_stuck_job:
			issues.append("STUCK_LONG_RUNNING_JOB")
		if is_failing_rep:
			issues.append("REPEATED_FAILURES")

		if is_offline:
			health_status = "UNHEALTHY"
			online_status = "OFFLINE"
		elif not redis_reachable or not db_reachable or unable_to_consume or is_stuck_job or is_failing_rep:
			health_status = "UNHEALTHY"
			online_status = "ONLINE"
		elif is_stale:
			health_status = "STALE"
			online_status = "ONLINE"
		else:
			# Idle workers with working Redis/DB and no stalled queue ARE HEALTHY!
			health_status = "HEALTHY"
			online_status = "ONLINE"

		summary["total"] += 1
		if online_status == "ONLINE":
			summary["online"] += 1
		else:
			summary["offline"] += 1
		if health_status == "HEALTHY":
			summary["healthy"] += 1
		else:
			summary["unhealthy"] += 1
		if is_stale:
			summary["stale"] += 1
		if activity_state == "BUSY":
			summary["busy"] += 1
		elif activity_state == "IDLE":
			summary["idle"] += 1
		if is_stuck_job:
			summary["stuck"] += 1
		if is_failing_rep:
			summary["repeatedly_failing"] += 1
		if unable_to_consume:
			summary["unable_to_consume"] += 1

		evaluated.append(
			{
				"worker_id": wid,
				"worker_name": raw.get("rq_worker_name") or wid,
				"worker_type": raw.get("worker_type"),
				"queue_name": qname,
				"node_name": raw.get("node_name"),
				"pid": raw.get("pid"),
				"role": raw.get("role") or role.upper(),
				"online_status": online_status,
				"health_status": health_status,
				"activity_status": activity_state,
				"started_at": raw.get("started_at"),
				"uptime_seconds": uptime_s,
				"last_heartbeat_at": raw.get("last_heartbeat_at"),
				"heartbeat_age_seconds": hb_age,
				"current_job_id": raw.get("current_job_id"),
				"current_event_id": raw.get("current_event_id"),
				"current_job_started_at": raw.get("current_job_started_at"),
				"current_job_duration_seconds": job_dur_s,
				"last_completed_job": raw.get("last_completed_job"),
				"last_completed_at": raw.get("last_completed_at"),
				"success_count": succ,
				"failure_count": fail,
				"last_error": raw.get("last_error"),
				"last_error_at": raw.get("last_error_at"),
				"redis_ok": redis_reachable,
				"db_ok": db_reachable,
				"worker_version": raw.get("worker_version") or get_worker_version(),
				"issues": issues,
				"source": raw.get("source") or "DB",
			}
		)

	return {
		"infra": infra,
		"rq_available": rq_ok,
		"thresholds": thresholds,
		"summary": summary,
		"workers": evaluated,
	}


def prune_stale_worker_heartbeats(
	*,
	max_age_seconds: int | None = None,
	live_worker_ids: set[str] | None = None,
	now_dt: datetime | None = None,
) -> int:
	"""Prune expired legacy/ephemeral and long-dead worker rows without touching active workers."""
	try:
		if not frappe.db.sql(
			"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'jk_sync_worker_heartbeat'"
		):
			return 0
	except Exception:
		return 0

	ref_now = _coerce_dt(now_dt) or _now_dt()
	thresholds = get_monitoring_thresholds()
	timeout_s = thresholds["heartbeat_timeout_seconds"]
	ephemeral_cutoff = ref_now - timedelta(seconds=timeout_s)
	dead_age_s = int(max_age_seconds) if max_age_seconds is not None else max(DEFAULT_DEAD_WORKER_PRUNE_SECONDS, timeout_s * 4)
	dead_cutoff = ref_now - timedelta(seconds=dead_age_s)

	active_ids = set(live_worker_ids or ())
	if not active_ids:
		try:
			rws, ok = _read_live_rq_workers()
			if ok:
				active_ids = {str(rw["worker_id"]) for rw in rws if rw.get("worker_id")}
		except Exception:
			pass

	rows = frappe.db.sql(
		f"""
		SELECT `worker_id`
		FROM {HEARTBEAT_TABLE}
		WHERE (
			(
				`worker_id` LIKE 's2sched-%%'
				OR `worker_id` LIKE 's3sched-%%'
				OR `worker_id` LIKE 'sched-%%'
				OR `worker_id` LIKE 'status-%%'
				OR (`worker_type` IN ('STAGE2_RQ', 'STAGE3_RQ') AND `worker_id` NOT LIKE 'rq:%%')
			)
			AND `last_heartbeat_at` < %s
		)
		OR `last_heartbeat_at` < %s
		LIMIT 500
		""",
		(ephemeral_cutoff, dead_cutoff),
	)
	to_delete = [str(r[0]) for r in rows if str(r[0]) not in active_ids]
	if not to_delete:
		return 0

	try:
		frappe.db.sql(
			f"DELETE FROM {HEARTBEAT_TABLE} WHERE `worker_id` IN %s",
			(tuple(to_delete),),
		)
		frappe.db.commit()
	except Exception:
		try:
			frappe.db.rollback()
		except Exception:
			pass
		return 0

	for wid in to_delete:
		_delete_redis_heartbeat(wid)
	return len(to_delete)


def collect_monitoring_snapshot(*, now_dt: datetime | None = None) -> dict[str, Any]:
	"""Periodic minute snapshot persisting live RQ heartbeats & backlog gauges for historical charts."""
	ref_now = _coerce_dt(now_dt) or _now_dt()
	cfg: dict[str, Any] = {}
	try:
		cfg = frappe.db.get_singles_dict("Branch Sync Config") or {}
	except Exception:
		cfg = {}

	is_cloud = cint(cfg.get("is_cloud", 0)) == 1
	role = "CLOUD" if is_cloud else "BRANCH"
	branch_id = str(cfg.get("branch_id") or "ALL").strip() or "ALL"

	# 1. Persist live RQ worker heartbeats so idle RQ workers appear in jk_sync_worker_heartbeat too
	rq_workers, rq_ok = _read_live_rq_workers()
	allowed = (
		{"jk_sync_stage2", "jk_sync_stage3", "default", "short", "long"}
		if is_cloud
		else {"default", "short", "long"}
	)
	online_workers = 0
	live_ids: set[str] = set()
	for rw in rq_workers:
		if not (set(rw.get("queues") or []) & allowed):
			continue
		online_workers += 1
		live_ids.add(str(rw["worker_id"]))
		emit_worker_heartbeat(
			worker_id=rw["worker_id"],
			worker_type=rw["worker_type"],
			queue_name=rw["queue_name"],
			role=role,
			state=rw["state"],
			pid=rw.get("pid"),
			node_name=rw.get("node_name"),
			started_at=_coerce_dt(rw.get("started_at")),
			last_heartbeat_at=_coerce_dt(rw.get("last_heartbeat_at")) or ref_now,
			current_job_id=rw.get("current_job_id"),
			current_job_started_at=_coerce_dt(rw.get("current_job_started_at")),
			success_count=int(rw.get("success_count") or 0),
			failure_count=int(rw.get("failure_count") or 0),
			redis_ok=rq_ok,
			db_ok=True,
			persist_db=True,
		)

	prune_stale_worker_heartbeats(live_worker_ids=live_ids, now_dt=ref_now)

	# 2. Sample backlog gauges into 1-minute bucket
	outbox_pending = 0
	stage2_pending = 0
	stage3_pending = 0
	try:
		if is_cloud:
			row = frappe.db.sql(
				"""
				SELECT
					SUM(CASE WHEN `status` IN ('RECEIVED', 'STAGE2_RETRY_WAIT') THEN 1 ELSE 0 END),
					SUM(CASE WHEN `status` IN ('STAGE2_DONE', 'STAGE3_RETRY_WAIT') THEN 1 ELSE 0 END)
				FROM `tabBranch Sync Inbox`
				"""
			)[0]
			stage2_pending = int(row[0] or 0)
			stage3_pending = int(row[1] or 0)
		else:
			outbox_pending = int(
				frappe.db.sql(
					"SELECT COUNT(*) FROM `tabBranch Sync Outbox` USE INDEX (idx_outbox_send) "
					"WHERE `status` IN ('PENDING', 'RETRY_SEND', 'RETRYABLE_FAILED', 'SENDING')"
				)[0][0]
			)
	except Exception:
		pass

	try:
		if frappe.db.sql(
			"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'jk_sync_metrics_bucket'"
		):
			ts = ref_now.replace(second=0, microsecond=0)
			frappe.db.sql(
				f"""
				INSERT INTO {METRICS_BUCKET_TABLE} (
					`bucket_start`, `role`, `branch_id`, `event_type`,
					`outbox_pending_gauge`, `stage2_pending_gauge`, `stage3_pending_gauge`, `workers_online_gauge`
				) VALUES (%s, %s, %s, 'ALL', %s, %s, %s, %s)
				ON DUPLICATE KEY UPDATE
					`outbox_pending_gauge` = VALUES(`outbox_pending_gauge`),
					`stage2_pending_gauge` = VALUES(`stage2_pending_gauge`),
					`stage3_pending_gauge` = VALUES(`stage3_pending_gauge`),
					`workers_online_gauge` = GREATEST(`workers_online_gauge`, VALUES(`workers_online_gauge`))
				""",
				(
					ts,
					role,
					"ALL" if is_cloud else branch_id,
					outbox_pending,
					stage2_pending,
					stage3_pending,
					online_workers,
				),
			)
			frappe.db.commit()
	except Exception:
		try:
			frappe.db.rollback()
		except Exception:
			pass

	return {
		"role": role,
		"online_rq_workers": online_workers,
		"outbox_pending": outbox_pending,
		"stage2_pending": stage2_pending,
		"stage3_pending": stage3_pending,
	}
