"""Phase 2.3 (Step 3) — Stage 3 Failure Classification, Fenced Retry/DLQ Handling,
Bounded Single-Pass Worker Orchestration, and RQ Job Adapter (`jk_sync_stage3`).

Orchestrates Steps 1–2 cleanly without duplicating lane claiming, dependency gating,
or ERPNext consolidation logic:
1. Centralized, conservative failure classifier (``classify_stage3_failure``) inspecting
   real Frappe, ERPNext (``NegativeStockError``, ``FiscalYearError``), PyMySQL, Phase 1B,
   Phase 1D, and Step 2 exception hierarchies.
2. Bounded exponential backoff with jitter (``Stage3RetryPolicy``,
   ``compute_stage3_retry_delay_seconds``) and dual-fenced single-increment retry/DLQ
   transitions (``handle_claimed_stage3_event_failure``) preserving ``L5 -> L3 [-> L7 -> L10]``.
3. Bounded single-pass worker orchestration (``run_stage3_worker_pass``) with:
   - Periodic expired lease recovery (``recover_expired_stage3_leases``)
   - Periodic Layer 2 orphan-lane self-healing (``recover_missing_stage3_group_lanes``)
   - Unknown-commit reconciliation on connection-lost errors (``reconcile_stage3_unknown_commit``)
   - Bounded post-pass L9 recompute draining and L10 DLQ propagation
4. RQ-executable bounded adapter (``execute_stage3_worker_job``, ``enqueue_stage3_worker_pass``)
   strictly gated by ``Branch Sync Config.is_cloud == 1`` and ``sync_v2_enabled == 1``.
"""

from __future__ import annotations

import random
import time
import traceback
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Callable

import frappe
import pymysql

from jk_sync.db.tx import (
	STAGE3_TIMEOUTS,
	FencingLostError,
	SyncTransactionBrokenError,
	SyncTransactionCommitError,
	is_connection_lost_error,
	strict_sync_transaction,
)
from jk_sync.sync.dependencies import (
	drain_dependency_recompute_batch,
	mark_anchor_dead_letter_in_tx,
	process_dlq_propagation_batch,
)
from jk_sync.sync.stage2_worker import (
	_DB_DEADLOCK_ERRNOS,
	_DB_IDLE_TX_TIMEOUT_ERRNOS,
	_DB_INFRA_CONN_ERRNOS,
	_DB_LOCK_TIMEOUT_ERRNOS,
	_DB_READ_ONLY_ERRNOS,
	_DB_STATEMENT_TIMEOUT_ERRNOS,
	_REDIS_TRANSIENT_ERRORS,
	DEFAULT_ERROR_LOG_MAX_LEN,
	DISPOSITION_FENCING_LOST,
	DISPOSITION_PERMANENT,
	DISPOSITION_RETRYABLE,
	_extract_mysql_errno,
	_is_primary_key_duplicate,
	_qualname,
	_sample_ts,
	redact_sensitive_text,
)
from jk_sync.sync.stage3 import (
	DEFAULT_STAGE3_MAX_RETRIES,
	STAGE3_CLAIM_IDLE_TX_TIMEOUT,
	STAGE3_CLAIM_MAX_STATEMENT_TIME,
	claim_next_stage3_event,
	fenced_update_stage3_claim_in_tx,
	list_claimable_stage3_groups,
	lock_and_verify_stage3_claim_in_tx,
	make_stage3_worker_id,
	recover_expired_stage3_leases,
	recover_missing_stage3_group_lanes,
	release_stage3_group_if_still_owned,
)
from jk_sync.sync.stage3_processor import (
	Stage3PermanentError,
	Stage3RetryableDependencyError,
	process_claimed_stage3_event,
	reconcile_stage3_unknown_commit,
)
from jk_sync.sync.validators import MultiWarehouseNotAllowedError, WarehouseValidationError

try:
	from erpnext.stock.stock_ledger import NegativeStockError as _NegativeStockError
except Exception:  # pragma: no cover
	_NegativeStockError = None

try:
	from erpnext.accounts.utils import FiscalYearError as _FiscalYearError
except Exception:  # pragma: no cover
	_FiscalYearError = None

# Default bounded worker-pass, retry, and RQ parameters
DEFAULT_STAGE3_RETRY_BASE_DELAY_SECONDS = 5.0
DEFAULT_STAGE3_RETRY_MIN_DELAY_SECONDS = 5.0
DEFAULT_STAGE3_RETRY_MAX_DELAY_SECONDS = 300.0
DEFAULT_STAGE3_RETRY_JITTER_RATIO = 0.2
DEFAULT_STAGE3_STOCK_SHORTAGE_MAX_RETRIES = 16
DEFAULT_STAGE3_STOCK_SHORTAGE_BASE_DELAY_SECONDS = 30.0
DEFAULT_STAGE3_STOCK_SHORTAGE_MAX_DELAY_SECONDS = 1800.0
DEFAULT_STAGE3_PASS_MAX_EVENTS = 40
DEFAULT_STAGE3_JOB_MAX_ROUNDS = 8
DEFAULT_STAGE3_PASS_MAX_DURATION_SECONDS = 180.0
DEFAULT_STAGE3_DLQ_PROPAGATION_MAX_BATCHES = 4
DEFAULT_STAGE3_DLQ_PROPAGATION_MAX_EVENTS_PER_BATCH = 100

STAGE3_DEFAULT_RQ_QUEUE = "jk_sync_stage3"
STAGE3_RQ_JOB_METHOD = "jk_sync.sync.stage3_worker.execute_stage3_worker_job"


@dataclass(frozen=True)
class Stage3FailureClassification:
	"""Structured output of the centralized Stage 3 exception classifier."""

	disposition: str  # "FENCING_LOST" | "RETRYABLE" | "PERMANENT"
	category: str
	error_code: str
	exception_type: str
	summary: str
	abort_worker_pass: bool = False
	is_unexpected: bool = False
	unknown_commit_possible: bool = False


@dataclass(frozen=True)
class Stage3RetryPolicy:
	"""Bounded exponential backoff with jitter and retry ceiling for Stage 3 failures."""

	max_retries: int = DEFAULT_STAGE3_MAX_RETRIES
	base_delay_seconds: float = DEFAULT_STAGE3_RETRY_BASE_DELAY_SECONDS
	min_delay_seconds: float = DEFAULT_STAGE3_RETRY_MIN_DELAY_SECONDS
	max_delay_seconds: float = DEFAULT_STAGE3_RETRY_MAX_DELAY_SECONDS
	jitter_ratio: float = DEFAULT_STAGE3_RETRY_JITTER_RATIO
	stock_shortage_max_retries: int | None = None
	stock_shortage_base_delay_seconds: float | None = None
	stock_shortage_max_delay_seconds: float | None = None

	def __post_init__(self) -> None:
		if int(self.max_retries) < 1:
			raise ValueError(f"max_retries must be >= 1, got {self.max_retries}")
		if float(self.base_delay_seconds) <= 0:
			raise ValueError(f"base_delay_seconds must be > 0, got {self.base_delay_seconds}")
		if float(self.min_delay_seconds) <= 0:
			raise ValueError(f"min_delay_seconds must be > 0, got {self.min_delay_seconds}")
		if float(self.max_delay_seconds) < float(self.min_delay_seconds):
			raise ValueError(
				f"max_delay_seconds ({self.max_delay_seconds}) must be >= min_delay_seconds ({self.min_delay_seconds})"
			)
		if not (0.0 <= float(self.jitter_ratio) <= 0.5):
			raise ValueError(f"jitter_ratio must be in [0.0, 0.5], got {self.jitter_ratio}")
		if self.stock_shortage_max_retries is not None and int(self.stock_shortage_max_retries) < 1:
			raise ValueError(
				f"stock_shortage_max_retries must be >= 1, got {self.stock_shortage_max_retries}"
			)
		if self.stock_shortage_base_delay_seconds is not None and float(self.stock_shortage_base_delay_seconds) <= 0:
			raise ValueError(
				f"stock_shortage_base_delay_seconds must be > 0, got {self.stock_shortage_base_delay_seconds}"
			)
		if (
			self.stock_shortage_max_delay_seconds is not None
			and float(self.stock_shortage_max_delay_seconds) < float(self.min_delay_seconds)
		):
			raise ValueError(
				f"stock_shortage_max_delay_seconds ({self.stock_shortage_max_delay_seconds}) "
				f"must be >= min_delay_seconds ({self.min_delay_seconds})"
			)


DEFAULT_STAGE3_RETRY_POLICY = Stage3RetryPolicy(
	stock_shortage_max_retries=DEFAULT_STAGE3_STOCK_SHORTAGE_MAX_RETRIES,
	stock_shortage_base_delay_seconds=DEFAULT_STAGE3_STOCK_SHORTAGE_BASE_DELAY_SECONDS,
	stock_shortage_max_delay_seconds=DEFAULT_STAGE3_STOCK_SHORTAGE_MAX_DELAY_SECONDS,
)


@dataclass(frozen=True)
class Stage3FailureTransitionResult:
	"""Result of applying a dual-fenced retry or dead-letter transition for one failed Stage 3 event."""

	event_id: str
	group_key: str
	outcome: str  # "RETRY_SCHEDULED" | "DEAD_LETTER_PERMANENT" | "DEAD_LETTER_MAX_RETRIES" | "FENCING_LOST"
	classification: Stage3FailureClassification
	new_inbox_status: str | None
	new_group_status: str | None
	new_group_fence_version: int | None
	new_event_fence_version: int | None
	retry_count: int | None
	next_retry_at: datetime | None
	dlq_propagation_enqueued: bool
	error_log_summary: str


@dataclass(frozen=True)
class Stage3EventPassRecord:
	"""Per-event summary recorded by ``run_stage3_worker_pass()``."""

	event_id: str
	group_key: str
	outcome: str  # "COMPLETED" | "DEFERRED" | "BLOCKED" | "RETRY_SCHEDULED" | "DEAD_LETTER" | "FENCING_LOST" | "INFRA_ABORTED"
	pos_invoice: str | None = None
	consolidated_sales_invoice: str | None = None
	new_inbox_status: str | None = None
	new_group_status: str | None = None
	new_group_fence_version: int | None = None
	new_event_fence_version: int | None = None
	retry_count: int | None = None
	next_retry_at: datetime | None = None
	error_code: str | None = None
	error_category: str | None = None
	error_summary: str | None = None
	reconciliation_mode: str | None = None
	dlq_propagation_enqueued: bool = False


@dataclass(frozen=True)
class Stage3WorkerPassResult:
	"""Structured summary returned by one bounded ``run_stage3_worker_pass()`` execution."""

	worker_id: str
	claimed_count: int
	processed_count: int
	completed_count: int
	deferred_count: int
	blocked_count: int
	retried_count: int
	dead_lettered_count: int
	fencing_lost_count: int
	unexpected_error_count: int
	unknown_commit_reconciled_count: int
	recovered_expired_groups_count: int
	recovered_expired_events_count: int
	recovered_missing_lanes_count: int
	recompute_drained_count: int
	dlq_propagation_batches_run: int
	dlq_propagation_transitioned_count: int
	stopped_due_to_time_budget: bool
	aborted_due_to_infra_error: bool
	events: tuple[Stage3EventPassRecord, ...]


# ---------------------------------------------------------------------------
# 1. Centralized Conservative Stage 3 Failure Classifier & Backoff
# ---------------------------------------------------------------------------


def format_stage3_error_diagnostic(
	classification: Stage3FailureClassification,
	exc: BaseException,
	*,
	max_len: int = DEFAULT_ERROR_LOG_MAX_LEN,
) -> str:
	"""Build a bounded, redacted diagnostic string suitable for ``tabBranch Sync Inbox.error_log``."""
	header = (
		f"[STAGE3:{classification.disposition}:{classification.category}:{classification.error_code}] "
		f"{classification.exception_type}: {classification.summary}"
	)
	if classification.is_unexpected and exc.__traceback__ is not None:
		try:
			frames = traceback.extract_tb(exc.__traceback__)
			tail_frames = frames[-4:] if len(frames) > 4 else frames
			compact_tb = " -> ".join(
				f"{f.filename.rsplit('/', 1)[-1]}:{f.lineno}({f.name})" for f in tail_frames
			)
			if compact_tb:
				header = f"{header} | trace: {compact_tb}"
		except Exception:
			pass

	if len(header) > max_len:
		return header[: max_len - 3] + "..."
	return header


def classify_stage3_failure(exc: BaseException) -> Stage3FailureClassification:
	"""Classify a Stage 3 consolidation exception using explicit, inheritance-aware rules."""
	exc_type = _qualname(exc)
	raw_msg = getattr(exc, "message", None) or str(exc) or exc_type
	summary = redact_sensitive_text(str(raw_msg))

	# 1. Fencing loss — stale worker MUST NOT retry or dead-letter
	if isinstance(exc, FencingLostError):
		return Stage3FailureClassification(
			disposition=DISPOSITION_FENCING_LOST,
			category="FENCING_LOST",
			error_code="FENCING_LOST",
			exception_type=exc_type,
			summary=summary,
		)

	# 2. Explicit Step 2 Stage 3 exceptions
	if isinstance(exc, Stage3RetryableDependencyError):
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="MISSING_PREREQUISITE",
			error_code="MISSING_STAGE3_DEPENDENCY",
			exception_type=exc_type,
			summary=summary,
		)

	if isinstance(exc, Stage3PermanentError):
		return Stage3FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_STAGE3",
			error_code=exc.error_code or "STAGE3_PERMANENT",
			exception_type=exc_type,
			summary=summary,
		)

	# 3. Phase 1D permanent single-warehouse exceptions
	if isinstance(exc, MultiWarehouseNotAllowedError):
		return Stage3FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_WAREHOUSE",
			error_code="MULTI_WAREHOUSE_NOT_ALLOWED",
			exception_type=exc_type,
			summary=summary,
		)
	if isinstance(exc, WarehouseValidationError):
		return Stage3FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_WAREHOUSE",
			error_code="WAREHOUSE_VALIDATION_ERROR",
			exception_type=exc_type,
			summary=summary,
		)

	# 4. Database contention, timeouts, read-only mode, and connection loss
	mysql_errno = _extract_mysql_errno(exc)

	if isinstance(exc, frappe.QueryDeadlockError) or mysql_errno in _DB_DEADLOCK_ERRNOS:
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_DEADLOCK",
			error_code="DB_DEADLOCK",
			exception_type=exc_type,
			summary=summary,
		)

	if isinstance(exc, frappe.QueryTimeoutError) or mysql_errno in _DB_LOCK_TIMEOUT_ERRNOS:
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_LOCK_TIMEOUT",
			error_code="DB_LOCK_TIMEOUT",
			exception_type=exc_type,
			summary=summary,
		)

	if mysql_errno in _DB_STATEMENT_TIMEOUT_ERRNOS:
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_STATEMENT_TIMEOUT",
			error_code="DB_STATEMENT_TIMEOUT",
			exception_type=exc_type,
			summary=summary,
		)

	if mysql_errno in _DB_IDLE_TX_TIMEOUT_ERRNOS:
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_IDLE_TX_TIMEOUT",
			error_code="DB_IDLE_TX_TIMEOUT",
			exception_type=exc_type,
			summary=summary,
			unknown_commit_possible=True,
		)

	if isinstance(exc, frappe.InReadOnlyMode) or mysql_errno in _DB_READ_ONLY_ERRNOS:
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_READ_ONLY",
			error_code="DB_READ_ONLY",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=True,
		)

	if isinstance(exc, (frappe.SessionStopped, frappe.ImproperDBConfigurationError)):
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="INFRASTRUCTURE_ERROR",
			error_code="SERVICE_UNAVAILABLE",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=True,
		)

	if (
		is_connection_lost_error(exc)
		or mysql_errno in _DB_INFRA_CONN_ERRNOS
		or isinstance(exc, (SyncTransactionBrokenError, ConnectionError))
	):
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_CONNECTION_LOST",
			error_code="DB_CONNECTION_LOST",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=True,
			unknown_commit_possible=True,
		)

	# 5. ERPNext / Frappe retryable subclasses of ValidationError (MUST precede base ValidationError!)
	if _NegativeStockError is not None and isinstance(exc, _NegativeStockError):
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="TRANSIENT_STOCK_SHORTAGE",
			error_code="NEGATIVE_STOCK",
			exception_type=exc_type,
			summary=summary,
		)

	if isinstance(
		exc,
		(
			frappe.QueueOverloaded,
			frappe.RateLimitExceededError,
			frappe.TooManyRequestsError,
			frappe.RetryBackgroundJobError,
			frappe.SessionBootFailed,
		),
	):
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="TEMPORARY_OPERATIONAL_ERROR",
			error_code="TEMPORARY_OPERATIONAL_ERROR",
			exception_type=exc_type,
			summary=summary,
		)

	if isinstance(exc, (frappe.TimestampMismatchError, frappe.DocumentLockedError)):
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="TRANSIENT_CONFLICT",
			error_code="TRANSIENT_DOCUMENT_CONFLICT",
			exception_type=exc_type,
			summary=summary,
		)

	if isinstance(exc, TimeoutError):
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="TIMEOUT",
			error_code="OPERATION_TIMEOUT",
			exception_type=exc_type,
			summary=summary,
		)

	if _REDIS_TRANSIENT_ERRORS and isinstance(exc, _REDIS_TRANSIENT_ERRORS):
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="CACHE_INFRASTRUCTURE_ERROR",
			error_code="CACHE_UNAVAILABLE",
			exception_type=exc_type,
			summary=summary,
		)

	# 6. Permanent ERPNext/Frappe business, permission, and integrity errors
	if isinstance(exc, frappe.CancelledLinkError):
		return Stage3FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_DEPENDENCY",
			error_code="CANCELLED_LINK",
			exception_type=exc_type,
			summary=summary,
		)

	if isinstance(exc, (frappe.LinkValidationError, frappe.DoesNotExistError)):
		return Stage3FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="MISSING_PREREQUISITE",
			error_code="MISSING_LINK_OR_DOC",
			exception_type=exc_type,
			summary=summary,
		)

	if _FiscalYearError is not None and isinstance(exc, _FiscalYearError):
		return Stage3FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_ACCOUNTING",
			error_code="FISCAL_YEAR_ERROR",
			exception_type=exc_type,
			summary=summary,
		)

	if isinstance(exc, (frappe.PermissionError, frappe.AuthenticationError)):
		return Stage3FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_PERMISSION",
			error_code="PERMISSION_DENIED",
			exception_type=exc_type,
			summary=summary,
		)

	if isinstance(exc, (frappe.DuplicateEntryError, pymysql.IntegrityError)):
		if _is_primary_key_duplicate(exc):
			return Stage3FailureClassification(
				disposition=DISPOSITION_RETRYABLE,
				category="TRANSIENT_CONFLICT",
				error_code="PK_DUPLICATE_RACE",
				exception_type=exc_type,
				summary=summary,
			)
		return Stage3FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_INTEGRITY",
			error_code="INTEGRITY_ERROR",
			exception_type=exc_type,
			summary=summary,
		)

	if isinstance(exc, (frappe.ValidationError, frappe.DataError, SyncTransactionCommitError)):
		return Stage3FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_VALIDATION",
			error_code="VALIDATION_ERROR",
			exception_type=exc_type,
			summary=summary,
		)

	# 7. Conservative fallback: unknown/unexpected exceptions are retryable up to max_retries
	return Stage3FailureClassification(
		disposition=DISPOSITION_RETRYABLE,
		category="UNEXPECTED_RETRYABLE",
		error_code="UNEXPECTED_ERROR",
		exception_type=exc_type,
		summary=summary,
		is_unexpected=True,
	)


def _resolve_stage3_retry_limits(
	policy: Stage3RetryPolicy,
	category: str | None = None,
) -> tuple[int, float, float]:
	"""Resolve `(max_retries, base_delay_seconds, max_delay_seconds)` honoring stock-shortage policy."""
	if category == "TRANSIENT_STOCK_SHORTAGE":
		conf = getattr(frappe, "conf", None) or {}
		raw_max_retries = conf.get("jk_sync_stage3_stock_shortage_max_retries")
		raw_base_delay = conf.get("jk_sync_stage3_stock_shortage_base_delay_seconds")
		raw_max_delay = conf.get("jk_sync_stage3_stock_shortage_max_delay_seconds")

		resolved_retries = (
			int(raw_max_retries)
			if raw_max_retries not in (None, "")
			else (
				int(policy.stock_shortage_max_retries)
				if policy.stock_shortage_max_retries is not None
				else int(policy.max_retries)
			)
		)
		resolved_base = (
			float(raw_base_delay)
			if raw_base_delay not in (None, "")
			else (
				float(policy.stock_shortage_base_delay_seconds)
				if policy.stock_shortage_base_delay_seconds is not None
				else float(policy.base_delay_seconds)
			)
		)
		resolved_cap = (
			float(raw_max_delay)
			if raw_max_delay not in (None, "")
			else (
				float(policy.stock_shortage_max_delay_seconds)
				if policy.stock_shortage_max_delay_seconds is not None
				else float(policy.max_delay_seconds)
			)
		)
		return (
			max(1, resolved_retries),
			max(float(policy.min_delay_seconds), resolved_base),
			max(float(policy.min_delay_seconds), resolved_cap),
		)

	return (
		int(policy.max_retries),
		float(policy.base_delay_seconds),
		float(policy.max_delay_seconds),
	)


def compute_stage3_retry_delay_seconds(
	next_retry_count: int,
	policy: Stage3RetryPolicy = DEFAULT_STAGE3_RETRY_POLICY,
	*,
	category: str | None = None,
	rng: Callable[[], float] | None = None,
) -> float:
	"""Compute bounded exponential backoff with jitter for ``next_retry_count`` (1-indexed)."""
	attempt = max(1, int(next_retry_count))
	_max_retries, base_delay, max_delay = _resolve_stage3_retry_limits(policy, category)
	raw_delay = float(base_delay) * (2 ** (attempt - 1))
	capped = min(float(max_delay), max(float(policy.min_delay_seconds), raw_delay))
	if policy.jitter_ratio > 0.0:
		rand_val = float(rng()) if rng is not None else random.random()
		rand_val = max(0.0, min(1.0, rand_val))
		factor = (1.0 - policy.jitter_ratio) + (2.0 * policy.jitter_ratio * rand_val)
		capped = capped * factor
	return max(float(policy.min_delay_seconds), min(float(max_delay), capped))


# ---------------------------------------------------------------------------
# 2. Dual-Fenced Failure Transition (Retry vs Dead-Letter + L7/L10)
# ---------------------------------------------------------------------------


def handle_claimed_stage3_event_failure(
	group_key: str,
	event_id: str,
	exc: BaseException,
	*,
	worker_id: str,
	claim_token: str,
	expected_group_fence_version: int,
	expected_event_fence_version: int,
	retry_policy: Stage3RetryPolicy = DEFAULT_STAGE3_RETRY_POLICY,
	now: datetime | None = None,
	rng: Callable[[], float] | None = None,
) -> Stage3FailureTransitionResult:
	"""Apply a dual-fenced Stage 3 failure transition (``STAGE3_RETRY_WAIT`` or ``DEAD_LETTER``).

	Lock order: ``L5 -> L3 [-> L7 (own anchor) -> L10 (BLOCK enqueue)]``.
	- ``FENCING_LOST``: performs guarded L5 release if still owned and never mutates L3.
	- ``RETRYABLE`` (under ceiling): increments ``retry_count`` once, schedules ``next_retry_at``,
	  sets ``status='STAGE3_RETRY_WAIT'``, ``failed_stage='STAGE3'``, releases ``L5`` to ``IDLE``,
	  and bumps both fences.
	- ``PERMANENT`` or ``retry_count + 1 >= max_retries``: sets ``status='DEAD_LETTER'``,
	  ``failed_stage='STAGE3'``, releases ``L5`` to ``IDLE``, bumps both fences, poisons own L7
	  anchor, and enqueues deduplicated L10 ``BLOCK`` propagation atomically.
	"""
	classification = classify_stage3_failure(exc)
	error_log = format_stage3_error_diagnostic(classification, exc)

	if classification.disposition == DISPOSITION_FENCING_LOST:
		try:
			release_stage3_group_if_still_owned(
				group_key,
				worker_id=worker_id,
				claim_token=claim_token,
				current_event_id=event_id,
				expected_group_fence_version=expected_group_fence_version,
			)
		except Exception:
			pass
		return Stage3FailureTransitionResult(
			event_id=event_id,
			group_key=group_key,
			outcome="FENCING_LOST",
			classification=classification,
			new_inbox_status=None,
			new_group_status=None,
			new_group_fence_version=None,
			new_event_fence_version=None,
			retry_count=None,
			next_retry_at=None,
			dlq_propagation_enqueued=False,
			error_log_summary=error_log,
		)

	ts = now or frappe.utils.now_datetime()
	frappe.db.rollback()
	try:
		from jk_sync.sync.runtime_locks import append_error_history, redact_sensitive_text
		from jk_sync.sync.status_feed import append_status_changes_in_tx

		with strict_sync_transaction(
			max_statement_time=STAGE3_CLAIM_MAX_STATEMENT_TIME,
			idle_tx_timeout=STAGE3_CLAIM_IDLE_TX_TIMEOUT,
			forbid_inner_commit=True,
		):
			_g_row, inbox_row = lock_and_verify_stage3_claim_in_tx(
				group_key,
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_group_fence_version=expected_group_fence_version,
				expected_event_fence_version=expected_event_fence_version,
				now=ts,
			)

			next_retry_count = int(inbox_row.get("retry_count") or 0) + 1
			is_permanent = classification.disposition == DISPOSITION_PERMANENT
			effective_max_retries, _b, _cap = _resolve_stage3_retry_limits(
				retry_policy, classification.category
			)
			exhausted = next_retry_count >= effective_max_retries
			short_sum = redact_sensitive_text(error_log, max_len=350)

			if is_permanent or exhausted:
				outcome = "DEAD_LETTER_PERMANENT" if is_permanent else "DEAD_LETTER_MAX_RETRIES"
				if exhausted and classification.category == "TRANSIENT_STOCK_SHORTAGE":
					guidance_note = (
						f"Stock shortage unresolved after {next_retry_count} attempts. "
						"Action: verify Stock Entry / Purchase Receipt synced into target warehouse, then reopen DEAD_LETTER Inbox row."
					)
					error_log = redact_sensitive_text(f"{error_log} | {guidance_note}", max_len=DEFAULT_ERROR_LOG_MAX_LEN) or error_log
					short_sum = redact_sensitive_text(f"{guidance_note} ({classification.summary})", max_len=350) or short_sum
				new_hist = append_error_history(
					inbox_row.get("error_history"),
					ts=ts,
					action=f"STAGE3_{outcome}",
					prev_status="STAGE3_PROCESSING",
					new_status="DEAD_LETTER",
					error_category=classification.category,
					actor=worker_id,
					summary=short_sum,
				)
				new_gf, new_ef = fenced_update_stage3_claim_in_tx(
					group_key,
					event_id,
					worker_id=worker_id,
					claim_token=claim_token,
					expected_group_fence_version=expected_group_fence_version,
					expected_event_fence_version=expected_event_fence_version,
					event_updates={
						"status": "DEAD_LETTER",
						"retry_count": next_retry_count,
						"next_retry_at": None,
						"failed_stage": "STAGE3",
						"error_category": str(classification.category or "STAGE3_DLQ")[:64],
						"last_error_summary": short_sum,
						"last_attempt_at": ts,
						"error_history": new_hist,
						"error_log": error_log,
					},
					release_group=True,
					clear_event_lease_fields=True,
					now=ts,
				)
				dlq_enqueued = False
				src_dt = (inbox_row.get("source_doctype") or "").strip()
				src_dn = (inbox_row.get("source_docname") or "").strip()
				if src_dt and src_dn:
					dlq_enqueued = mark_anchor_dead_letter_in_tx(
						src_dt,
						src_dn,
						dead_letter_event_id=event_id,
						now=ts,
					)
				append_status_changes_in_tx(
					[
						{
							"branch_id": inbox_row["branch_id"],
							"event_id": event_id,
							"prev_status": "STAGE3_PROCESSING",
							"status": "DEAD_LETTER",
							"error_summary": short_sum,
							"changed_at": ts,
						}
					],
					now=ts,
				)
				return Stage3FailureTransitionResult(
					event_id=event_id,
					group_key=group_key,
					outcome=outcome,
					classification=classification,
					new_inbox_status="DEAD_LETTER",
					new_group_status="IDLE",
					new_group_fence_version=new_gf,
					new_event_fence_version=new_ef,
					retry_count=next_retry_count,
					next_retry_at=None,
					dlq_propagation_enqueued=bool(dlq_enqueued),
					error_log_summary=error_log,
				)

			delay_sec = compute_stage3_retry_delay_seconds(
				next_retry_count,
				retry_policy,
				category=classification.category,
				rng=rng,
			)
			next_retry_at = ts + timedelta(seconds=delay_sec)
			new_hist = append_error_history(
				inbox_row.get("error_history"),
				ts=ts,
				action="STAGE3_RETRY_SCHEDULED",
				prev_status="STAGE3_PROCESSING",
				new_status="STAGE3_RETRY_WAIT",
				error_category=classification.category,
				actor=worker_id,
				summary=short_sum,
			)
			new_gf, new_ef = fenced_update_stage3_claim_in_tx(
				group_key,
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_group_fence_version=expected_group_fence_version,
				expected_event_fence_version=expected_event_fence_version,
				event_updates={
					"status": "STAGE3_RETRY_WAIT",
					"retry_count": next_retry_count,
					"next_retry_at": next_retry_at,
					"failed_stage": "STAGE3",
					"error_category": str(classification.category or "RETRYABLE")[:64],
					"last_error_summary": short_sum,
					"last_attempt_at": ts,
					"error_history": new_hist,
					"error_log": error_log,
				},
				release_group=True,
				clear_event_lease_fields=True,
				now=ts,
			)
			append_status_changes_in_tx(
				[
					{
						"branch_id": inbox_row["branch_id"],
						"event_id": event_id,
						"prev_status": "STAGE3_PROCESSING",
						"status": "STAGE3_RETRY_WAIT",
						"error_summary": short_sum,
						"changed_at": ts,
					}
				],
				now=ts,
			)
			return Stage3FailureTransitionResult(
				event_id=event_id,
				group_key=group_key,
				outcome="RETRY_SCHEDULED",
				classification=classification,
				new_inbox_status="STAGE3_RETRY_WAIT",
				new_group_status="IDLE",
				new_group_fence_version=new_gf,
				new_event_fence_version=new_ef,
				retry_count=next_retry_count,
				next_retry_at=next_retry_at,
				dlq_propagation_enqueued=False,
				error_log_summary=error_log,
			)
	except FencingLostError:
		try:
			release_stage3_group_if_still_owned(
				group_key,
				worker_id=worker_id,
				claim_token=claim_token,
				current_event_id=event_id,
				expected_group_fence_version=expected_group_fence_version,
			)
		except Exception:
			pass
		return Stage3FailureTransitionResult(
			event_id=event_id,
			group_key=group_key,
			outcome="FENCING_LOST",
			classification=classification,
			new_inbox_status=None,
			new_group_status=None,
			new_group_fence_version=None,
			new_event_fence_version=None,
			retry_count=None,
			next_retry_at=None,
			dlq_propagation_enqueued=False,
			error_log_summary=error_log,
		)


# ---------------------------------------------------------------------------
# 3. Bounded Single-Pass Stage 3 Worker Orchestration
# ---------------------------------------------------------------------------


def run_stage3_worker_pass(
	*,
	worker_id: str | None = None,
	max_events: int = DEFAULT_STAGE3_PASS_MAX_EVENTS,
	lease_ttl_seconds: int = STAGE3_TIMEOUTS.lease_ttl,
	max_duration_seconds: float | None = DEFAULT_STAGE3_PASS_MAX_DURATION_SECONDS,
	retry_policy: Stage3RetryPolicy = DEFAULT_STAGE3_RETRY_POLICY,
	group_keys: list[str] | tuple[str, ...] | None = None,
	branch_ids: list[str] | tuple[str, ...] | None = None,
	recover_expired_leases: bool = True,
	recover_missing_lanes: bool = True,
	drain_recompute: bool = True,
	propagate_dlq: bool = True,
	dlq_propagation_max_batches: int = DEFAULT_STAGE3_DLQ_PROPAGATION_MAX_BATCHES,
	now: datetime | None = None,
	clock: Callable[[], datetime] | None = None,
	monotonic_clock: Callable[[], float] | None = None,
	rng: Callable[[], float] | None = None,
) -> Stage3WorkerPassResult:
	"""Execute one bounded Stage 3 consolidation pass across eligible warehouse/non-stock lanes.

	Guarantees:
	- Bounded by both ``max_events`` and ``max_duration_seconds`` (no infinite polling loop).
	- Runs periodic ``recover_expired_stage3_leases()`` and Layer 2
	  ``recover_missing_stage3_group_lanes()`` independently of whether other lanes are busy.
	- Attempts ``reconcile_stage3_unknown_commit()`` on connection-lost errors before falling
	  back to failure classification/retry.
	- Drains bounded L9 dependency recompute and L10 DLQ propagation at pass completion.
	"""
	if int(max_events) < 1:
		raise ValueError(f"max_events must be >= 1, got {max_events}")
	if int(lease_ttl_seconds) < 1:
		raise ValueError(f"lease_ttl_seconds must be >= 1, got {lease_ttl_seconds}")
	if max_duration_seconds is not None and float(max_duration_seconds) <= 0:
		raise ValueError(f"max_duration_seconds must be > 0, got {max_duration_seconds}")

	effective_worker_id = (worker_id or make_stage3_worker_id()).strip()
	mono = monotonic_clock or time.monotonic
	pass_start_mono = mono()

	recovered_groups_count = 0
	recovered_events_count = 0
	recovered_missing_lanes_count = 0

	# Pre-pass maintenance: recover expired Stage 3 leases and self-heal missing lanes
	start_ts = _sample_ts(now, clock)
	if recover_expired_leases:
		rec_leases = recover_expired_stage3_leases(
			now=start_ts,
			max_retries=retry_policy.max_retries,
			group_keys=group_keys,
			branch_ids=branch_ids,
		)
		recovered_groups_count = len(rec_leases.recovered_groups)
		recovered_events_count = len(rec_leases.recovered_events) + len(rec_leases.orphan_events_recovered)

	if recover_missing_lanes:
		rec_lanes = recover_missing_stage3_group_lanes(branch_ids=branch_ids)
		recovered_missing_lanes_count = len(rec_lanes.created_group_keys)

	records: list[Stage3EventPassRecord] = []
	claimed_count = 0
	completed_count = 0
	deferred_count = 0
	blocked_count = 0
	retried_count = 0
	dead_lettered_count = 0
	fencing_lost_count = 0
	unexpected_error_count = 0
	unknown_commit_reconciled_count = 0
	stopped_due_to_time_budget = False
	aborted_due_to_infra_error = False

	for _ in range(int(max_events)):
		if max_duration_seconds is not None and (mono() - pass_start_mono) >= float(max_duration_seconds):
			stopped_due_to_time_budget = True
			break

		claim_ts = _sample_ts(now, clock)
		claimed = claim_next_stage3_event(
			worker_id=effective_worker_id,
			lease_ttl_seconds=int(lease_ttl_seconds),
			now=claim_ts,
			group_keys=group_keys,
			branch_ids=branch_ids,
			recover_missing_lanes=False,
		)
		if claimed is None:
			break

		claimed_count += 1
		try:
			proc_res = process_claimed_stage3_event(
				claimed.group_key,
				claimed.event_id,
				worker_id=claimed.worker_id,
				claim_token=claimed.claim_token,
				expected_group_fence_version=claimed.group_fence_version,
				expected_event_fence_version=claimed.event_fence_version,
				now=now,
				clock=clock,
			)
			if proc_res.outcome == "COMPLETED":
				completed_count += 1
			elif proc_res.outcome == "DEFERRED":
				deferred_count += 1
			else:
				blocked_count += 1

			records.append(
				Stage3EventPassRecord(
					event_id=claimed.event_id,
					group_key=claimed.group_key,
					outcome=proc_res.outcome,
					pos_invoice=proc_res.pos_invoice,
					consolidated_sales_invoice=proc_res.consolidated_sales_invoice,
					new_inbox_status=proc_res.new_inbox_status,
					new_group_status=proc_res.new_group_status,
					new_group_fence_version=proc_res.new_group_fence_version,
					new_event_fence_version=proc_res.new_event_fence_version,
					reconciliation_mode=proc_res.reconciliation_mode,
				)
			)
		except Exception as exc:
			classification = classify_stage3_failure(exc)
			if classification.is_unexpected:
				unexpected_error_count += 1

			# On connection-lost / unknown-commit errors, reconcile DB state before retrying!
			if classification.unknown_commit_possible:
				reconcile_ts = _sample_ts(now, clock)
				try:
					rec_res = reconcile_stage3_unknown_commit(
						claimed.group_key,
						claimed.event_id,
						worker_id=claimed.worker_id,
						claim_token=claimed.claim_token,
						expected_group_fence_version=claimed.group_fence_version,
						expected_event_fence_version=claimed.event_fence_version,
						now=reconcile_ts,
					)
				except FencingLostError:
					fencing_lost_count += 1
					records.append(
						Stage3EventPassRecord(
							event_id=claimed.event_id,
							group_key=claimed.group_key,
							outcome="FENCING_LOST",
							error_code="FENCING_LOST",
							error_category="FENCING_LOST",
							error_summary=classification.summary,
						)
					)
					if classification.abort_worker_pass:
						aborted_due_to_infra_error = True
						break
					continue
				except Exception:
					# DB still unreachable -> abort worker pass cleanly; lease expiry will recover
					aborted_due_to_infra_error = True
					records.append(
						Stage3EventPassRecord(
							event_id=claimed.event_id,
							group_key=claimed.group_key,
							outcome="INFRA_ABORTED",
							error_code=classification.error_code,
							error_category=classification.category,
							error_summary=classification.summary,
						)
					)
					break

				if rec_res is not None and rec_res.outcome == "COMPLETED":
					completed_count += 1
					unknown_commit_reconciled_count += 1
					records.append(
						Stage3EventPassRecord(
							event_id=claimed.event_id,
							group_key=claimed.group_key,
							outcome="COMPLETED",
							pos_invoice=rec_res.pos_invoice,
							consolidated_sales_invoice=rec_res.consolidated_sales_invoice,
							new_inbox_status=rec_res.new_inbox_status,
							new_group_status=rec_res.new_group_status,
							new_group_fence_version=rec_res.new_group_fence_version,
							new_event_fence_version=rec_res.new_event_fence_version,
							reconciliation_mode=rec_res.reconciliation_mode,
						)
					)
					if classification.abort_worker_pass:
						aborted_due_to_infra_error = True
						break
					continue

			fail_ts = _sample_ts(now, clock)
			trans = handle_claimed_stage3_event_failure(
				claimed.group_key,
				claimed.event_id,
				exc,
				worker_id=claimed.worker_id,
				claim_token=claimed.claim_token,
				expected_group_fence_version=claimed.group_fence_version,
				expected_event_fence_version=claimed.event_fence_version,
				retry_policy=retry_policy,
				now=fail_ts,
				rng=rng,
			)

			if trans.outcome == "FENCING_LOST":
				fencing_lost_count += 1
				rec_outcome = "FENCING_LOST"
			elif trans.outcome == "RETRY_SCHEDULED":
				retried_count += 1
				rec_outcome = "RETRY_SCHEDULED"
			else:
				dead_lettered_count += 1
				rec_outcome = "DEAD_LETTER"

			records.append(
				Stage3EventPassRecord(
					event_id=claimed.event_id,
					group_key=claimed.group_key,
					outcome=rec_outcome,
					new_inbox_status=trans.new_inbox_status,
					new_group_status=trans.new_group_status,
					new_group_fence_version=trans.new_group_fence_version,
					new_event_fence_version=trans.new_event_fence_version,
					retry_count=trans.retry_count,
					next_retry_at=trans.next_retry_at,
					error_code=trans.classification.error_code,
					error_category=trans.classification.category,
					error_summary=trans.error_log_summary,
					dlq_propagation_enqueued=trans.dlq_propagation_enqueued,
				)
			)

			if classification.abort_worker_pass:
				aborted_due_to_infra_error = True
				break

	# Post-pass bounded maintenance: L9 recompute drain + L10 DLQ propagation
	recompute_drained_count = 0
	dlq_batches_run = 0
	dlq_transitioned_count = 0

	if not aborted_due_to_infra_error:
		if drain_recompute and (completed_count > 0 or recovered_events_count > 0):
			try:
				rec_drain = drain_dependency_recompute_batch(now=_sample_ts(now, clock), limit=100)
				recompute_drained_count = len(rec_drain.processed_events)
			except Exception as rec_exc:
				frappe.logger("jk_sync").warning(
					"Stage 3 worker pass %s post-pass L9 recompute drain failed: %s",
					effective_worker_id,
					rec_exc,
				)

		if propagate_dlq and (dead_lettered_count > 0 or blocked_count > 0 or recovered_events_count > 0):
			for _ in range(max(0, int(dlq_propagation_max_batches))):
				try:
					dlq_res = process_dlq_propagation_batch(
						worker_id=effective_worker_id,
						batch_limit=DEFAULT_STAGE3_DLQ_PROPAGATION_MAX_EVENTS_PER_BATCH,
						now=_sample_ts(now, clock),
					)
				except Exception as dlq_exc:
					frappe.logger("jk_sync").warning(
						"Stage 3 worker pass %s post-pass L10 propagation failed: %s",
						effective_worker_id,
						dlq_exc,
					)
					break
				if not dlq_res.acquired_runner_lock or dlq_res.task_id is None:
					break
				dlq_batches_run += 1
				dlq_transitioned_count += len(dlq_res.transitioned_events)

	return Stage3WorkerPassResult(
		worker_id=effective_worker_id,
		claimed_count=claimed_count,
		processed_count=len(records),
		completed_count=completed_count,
		deferred_count=deferred_count,
		blocked_count=blocked_count,
		retried_count=retried_count,
		dead_lettered_count=dead_lettered_count,
		fencing_lost_count=fencing_lost_count,
		unexpected_error_count=unexpected_error_count,
		unknown_commit_reconciled_count=unknown_commit_reconciled_count,
		recovered_expired_groups_count=recovered_groups_count,
		recovered_expired_events_count=recovered_events_count,
		recovered_missing_lanes_count=recovered_missing_lanes_count,
		recompute_drained_count=recompute_drained_count,
		dlq_propagation_batches_run=dlq_batches_run,
		dlq_propagation_transitioned_count=dlq_transitioned_count,
		stopped_due_to_time_budget=stopped_due_to_time_budget,
		aborted_due_to_infra_error=aborted_due_to_infra_error,
		events=tuple(records),
	)


# ---------------------------------------------------------------------------
# 4. RQ Worker Adapter (Feature-Flag Gated, Timeout-Hierarchy Safe)
# ---------------------------------------------------------------------------


def _is_stage3_cloud_worker_enabled() -> bool:
	"""Return True ONLY when ``Branch Sync Config.is_cloud == 1`` and ``sync_v2_enabled == 1``."""
	try:
		cfg = frappe.db.get_singles_dict("Branch Sync Config") or {}
		return int(cfg.get("is_cloud") or 0) == 1 and int(cfg.get("sync_v2_enabled") or 0) == 1
	except Exception:
		return False


def serialize_stage3_worker_pass_result(result: Stage3WorkerPassResult) -> dict[str, Any]:
	"""Convert ``Stage3WorkerPassResult`` into a JSON-serializable dict for RQ / observability."""
	return {
		"skipped": False,
		"worker_id": result.worker_id,
		"claimed_count": result.claimed_count,
		"processed_count": result.processed_count,
		"completed_count": result.completed_count,
		"deferred_count": result.deferred_count,
		"blocked_count": result.blocked_count,
		"retried_count": result.retried_count,
		"dead_lettered_count": result.dead_lettered_count,
		"fencing_lost_count": result.fencing_lost_count,
		"unexpected_error_count": result.unexpected_error_count,
		"unknown_commit_reconciled_count": result.unknown_commit_reconciled_count,
		"recovered_expired_groups_count": result.recovered_expired_groups_count,
		"recovered_expired_events_count": result.recovered_expired_events_count,
		"recovered_missing_lanes_count": result.recovered_missing_lanes_count,
		"recompute_drained_count": result.recompute_drained_count,
		"dlq_propagation_batches_run": result.dlq_propagation_batches_run,
		"dlq_propagation_transitioned_count": result.dlq_propagation_transitioned_count,
		"stopped_due_to_time_budget": result.stopped_due_to_time_budget,
		"aborted_due_to_infra_error": result.aborted_due_to_infra_error,
		"events": [
			{
				"event_id": ev.event_id,
				"group_key": ev.group_key,
				"outcome": ev.outcome,
				"pos_invoice": ev.pos_invoice,
				"consolidated_sales_invoice": ev.consolidated_sales_invoice,
				"new_inbox_status": ev.new_inbox_status,
				"new_group_status": ev.new_group_status,
				"new_group_fence_version": ev.new_group_fence_version,
				"new_event_fence_version": ev.new_event_fence_version,
				"retry_count": ev.retry_count,
				"next_retry_at": ev.next_retry_at.isoformat() if ev.next_retry_at else None,
				"error_code": ev.error_code,
				"error_category": ev.error_category,
				"error_summary": ev.error_summary,
				"reconciliation_mode": ev.reconciliation_mode,
				"dlq_propagation_enqueued": ev.dlq_propagation_enqueued,
			}
			for ev in result.events
		],
	}


def _has_ready_stage3_work(
	*,
	branch_ids: list[str] | tuple[str, ...] | None = None,
	group_keys: list[str] | tuple[str, ...] | None = None,
	now: datetime | None = None,
) -> bool:
	"""Return True iff at least one claimable Stage 3 group has a runnable chronological head now."""
	ts = now or frappe.utils.now_datetime()
	groups = list_claimable_stage3_groups(branch_ids=branch_ids, group_keys=group_keys, now=ts)
	if not groups:
		return False

	clean_branches: tuple[str, ...] | None = None
	branch_sql = ""
	if branch_ids is not None:
		clean_branches = tuple(b for b in branch_ids if b)
		if not clean_branches:
			return False
		branch_sql = " AND `branch_id` IN %s"

	for grp in groups:
		if grp.get("lane_type") != "WAREHOUSE":
			return True
		head_params: list[Any] = [grp["group_key"]]
		if clean_branches is not None:
			head_params.append(clean_branches)
		head_rows = frappe.db.sql(
			f"""
			SELECT `next_retry_at`
			FROM `tabBranch Sync Inbox`
			WHERE `stage3_group_key` = %s
				AND `status` IN ('STAGE2_DONE', 'STAGE3_RETRY_WAIT')
				AND `warehouses_verified` = 1
				AND `unmet_stage3_deps` = 0
				{branch_sql}
			ORDER BY `posting_datetime` ASC, `branch_id` ASC, `branch_seq_id` ASC, `name` ASC
			LIMIT 1
			""",
			tuple(head_params),
		)
		if head_rows:
			head_next = head_rows[0][0]
			if head_next is None or head_next <= ts:
				return True

	return False


def execute_stage3_worker_job(
	*,
	worker_id: str | None = None,
	max_events: int = DEFAULT_STAGE3_PASS_MAX_EVENTS,
	lease_ttl_seconds: int = STAGE3_TIMEOUTS.lease_ttl,
	max_duration_seconds: float | None = DEFAULT_STAGE3_PASS_MAX_DURATION_SECONDS,
	group_keys: list[str] | tuple[str, ...] | None = None,
	branch_ids: list[str] | tuple[str, ...] | None = None,
	recover_expired_leases: bool = True,
	recover_missing_lanes: bool = True,
	drain_recompute: bool = True,
	propagate_dlq: bool = True,
	dlq_propagation_max_batches: int = DEFAULT_STAGE3_DLQ_PROPAGATION_MAX_BATCHES,
	max_rounds: int = DEFAULT_STAGE3_JOB_MAX_ROUNDS,
	self_reenqueue: bool = True,
	require_enabled: bool = True,
) -> dict[str, Any]:
	"""RQ-executable bounded multi-round Stage 3 job adapter (`jk_sync_stage3`).

	- Enforces ``Branch Sync Config.is_cloud == 1`` and ``sync_v2_enabled == 1`` by default.
	- Caps ``max_duration_seconds`` strictly below ``STAGE3_TIMEOUTS.rq_job_timeout`` (240s).
	- Self-re-enqueues cleanly when claimable Stage 3 work still remains.
	"""
	if require_enabled and not _is_stage3_cloud_worker_enabled():
		return {
			"skipped": True,
			"reason": "SYNC_V2_DISABLED_OR_NOT_CLOUD",
			"claimed_count": 0,
			"processed_count": 0,
		}

	effective_max_duration = max_duration_seconds
	if effective_max_duration is not None:
		max_safe_budget = float(STAGE3_TIMEOUTS.rq_job_timeout) - 15.0
		if float(effective_max_duration) > max_safe_budget:
			effective_max_duration = max_safe_budget

	from jk_sync.sync.heartbeat import WorkerHeartbeatSession, record_metric_bucket

	job_start_mono = time.monotonic()
	rounds_limit = max(1, int(max_rounds))
	first_summary: dict[str, Any] | None = None
	agg_events: list[dict[str, Any]] = []
	totals = {
		"claimed_count": 0,
		"processed_count": 0,
		"completed_count": 0,
		"deferred_count": 0,
		"blocked_count": 0,
		"retried_count": 0,
		"dead_lettered_count": 0,
		"fencing_lost_count": 0,
		"unexpected_error_count": 0,
		"unknown_commit_reconciled_count": 0,
		"recovered_expired_groups_count": 0,
		"recovered_expired_events_count": 0,
		"recovered_missing_lanes_count": 0,
		"recompute_drained_count": 0,
		"dlq_propagation_batches_run": 0,
		"dlq_propagation_transitioned_count": 0,
	}
	stopped_due_to_time_budget = False
	aborted_due_to_infra_error = False
	rounds_run = 0

	with WorkerHeartbeatSession(
		worker_type="STAGE3_RQ",
		queue_name="jk_sync_stage3",
		role="CLOUD",
		worker_id=worker_id,
		job_id="stage3_worker_job",
	) as hb:
		for round_idx in range(rounds_limit):
			remaining_budget = effective_max_duration
			if effective_max_duration is not None:
				elapsed = time.monotonic() - job_start_mono
				remaining_budget = float(effective_max_duration) - elapsed
				if remaining_budget <= 1.0:
					stopped_due_to_time_budget = True
					break

			hb.set_busy(job_id=f"stage3_round_{round_idx + 1}")
			round_start_mono = time.monotonic()
			result = run_stage3_worker_pass(
				worker_id=worker_id,
				max_events=max_events,
				lease_ttl_seconds=lease_ttl_seconds,
				max_duration_seconds=remaining_budget,
				group_keys=group_keys,
				branch_ids=branch_ids,
				recover_expired_leases=(recover_expired_leases if round_idx == 0 else False),
				recover_missing_lanes=(recover_missing_lanes if round_idx == 0 else False),
				drain_recompute=drain_recompute,
				propagate_dlq=propagate_dlq,
				dlq_propagation_max_batches=dlq_propagation_max_batches,
			)
			round_ms = int((time.monotonic() - round_start_mono) * 1000)
			rounds_run += 1
			if result.aborted_due_to_infra_error:
				hb.record_failure("stage3_round", "Stage 3 infrastructure error")
				frappe.logger("jk_sync").warning(
					"Stage 3 RQ worker pass %s aborted due to infrastructure error (claimed=%s, processed=%s)",
					result.worker_id,
					result.claimed_count,
					result.processed_count,
				)

			serialized = serialize_stage3_worker_pass_result(result)
			if first_summary is None:
				first_summary = serialized
			for key in totals:
				totals[key] += int(serialized.get(key) or 0)
			agg_events.extend(serialized.get("events") or [])
			stopped_due_to_time_budget = stopped_due_to_time_budget or bool(result.stopped_due_to_time_budget)
			aborted_due_to_infra_error = aborted_due_to_infra_error or bool(result.aborted_due_to_infra_error)

			comp_c = int(serialized.get("completed_count") or 0)
			ret_c = int(serialized.get("retried_count") or 0)
			dlq_c = int(serialized.get("dead_lettered_count") or 0)
			blk_c = int(serialized.get("blocked_count") or 0)
			if comp_c > 0:
				hb.record_success(
					serialized.get("events", [{}])[-1].get("event_id") if serialized.get("events") else None,
					count=comp_c,
				)
			if ret_c + dlq_c > 0:
				hb.record_failure("stage3", f"retried={ret_c}, dlq={dlq_c}", count=ret_c + dlq_c)
			if result.claimed_count > 0:
				per_ev_ms = [max(1, round_ms // max(1, int(result.claimed_count)))] * max(1, comp_c)
				record_metric_bucket(
					role="CLOUD",
					branch_id=(branch_ids[0] if branch_ids and len(branch_ids) == 1 else "ALL"),
					event_type="STAGE3",
					processed=comp_c,
					retried=ret_c,
					dead_letter=dlq_c,
					blocked=blk_c,
					failed=ret_c + dlq_c,
					duration_ms_samples=per_ev_ms,
				)

			if (
				result.claimed_count < int(max_events)
				or result.claimed_count == 0
				or result.aborted_due_to_infra_error
				or result.stopped_due_to_time_budget
			):
				break

	self_reenqueued = False
	if (
		self_reenqueue
		and totals["claimed_count"] > 0
		and not aborted_due_to_infra_error
		and _has_ready_stage3_work(branch_ids=branch_ids, group_keys=group_keys)
	):
		reenq = enqueue_stage3_worker_pass(
			enqueue_after_commit=False,
			deduplicate=True,
			require_enabled=require_enabled,
			raise_on_error=False,
			max_events=max_events,
			lease_ttl_seconds=lease_ttl_seconds,
			max_duration_seconds=max_duration_seconds,
			group_keys=group_keys,
			branch_ids=branch_ids,
		)
		self_reenqueued = bool(reenq)

	out = dict(first_summary or {"skipped": False})
	out.update(totals)
	out["stopped_due_to_time_budget"] = stopped_due_to_time_budget
	out["aborted_due_to_infra_error"] = aborted_due_to_infra_error
	out["events"] = agg_events
	out["rounds_run"] = rounds_run
	out["self_reenqueued"] = self_reenqueued
	return out


def _select_dedup_stage3_job_id() -> str | None:
	"""Pick an available multi-slot queued job ID (`:0`..`:3`) so at most 1 queued follow-up exists per wave."""
	from frappe.utils.background_jobs import get_job_status

	for slot in (0, 1, 2, 3):
		cand = f"jk_sync:stage3:dispatch:{slot}"
		st = get_job_status(cand)
		st_val = str(getattr(st, "value", st) or "").lower()
		if st_val == "queued":
			return None
		if st_val != "started":
			return cand
	return None


def enqueue_stage3_worker_pass(
	*,
	queue: str = STAGE3_DEFAULT_RQ_QUEUE,
	timeout: int = STAGE3_TIMEOUTS.rq_job_timeout,
	enqueue_after_commit: bool = True,
	job_id: str | None = None,
	deduplicate: bool = False,
	require_enabled: bool = True,
	raise_on_error: bool = True,
	**job_kwargs: Any,
) -> Any | None:
	"""Enqueue one bounded ``execute_stage3_worker_job`` on ``jk_sync_stage3`` via Frappe RQ."""
	if require_enabled and not _is_stage3_cloud_worker_enabled():
		return None

	lease_ttl = int(job_kwargs.get("lease_ttl_seconds", STAGE3_TIMEOUTS.lease_ttl))
	if int(timeout) < 1:
		raise ValueError(f"timeout must be >= 1, got {timeout}")
	if int(timeout) >= lease_ttl:
		raise ValueError(
			f"RQ job timeout ({timeout}s) must be strictly less than Stage 3 lease_ttl ({lease_ttl}s)"
		)

	try:
		resolved_job_id = job_id
		if deduplicate and not resolved_job_id:
			resolved_job_id = _select_dedup_stage3_job_id()
			if not resolved_job_id:
				return None

		enqueue_kwargs: dict[str, Any] = {
			"queue": queue,
			"timeout": int(timeout),
			"enqueue_after_commit": bool(enqueue_after_commit),
			"require_enabled": require_enabled,
			**job_kwargs,
		}
		if resolved_job_id:
			enqueue_kwargs["job_id"] = resolved_job_id
			if deduplicate:
				enqueue_kwargs["deduplicate"] = True

		return frappe.enqueue(STAGE3_RQ_JOB_METHOD, **enqueue_kwargs)
	except Exception:
		if raise_on_error:
			raise
		frappe.logger("jk_sync").warning(
			"Stage 3 RQ enqueue failed cleanly (queue=%s); fallback cron sweep will recover",
			queue,
			exc_info=True,
		)
		return None


def scheduled_stage3_fallback() -> dict[str, Any]:
	"""Scheduled Cloud fallback sweep: recovers Stage 3 expired leases, missing lanes, retries, DLQ."""
	if not _is_stage3_cloud_worker_enabled():
		return {"skipped": True, "reason": "SYNC_V2_DISABLED_OR_NOT_CLOUD"}

	from jk_sync.sync.dependencies import drain_dependency_recompute_batch, process_dlq_propagation_batch
	from jk_sync.sync.runtime_locks import acquire_runtime_lease, release_runtime_lease
	from jk_sync.sync.stage3 import recover_expired_stage3_leases, recover_missing_stage3_group_lanes

	owner_id = f"s3sched-{frappe.generate_hash(length=8)}"
	tok = str(uuid.uuid4())
	lease = acquire_runtime_lease("stage3_scheduler_fallback", owner_id, tok, lease_seconds=60)
	if not lease.get("acquired"):
		return {"skipped": True, "reason": "STAGE3_FALLBACK_LOCK_HELD"}

	fv = int(lease["fence_version"])
	from jk_sync.sync.heartbeat import WorkerHeartbeatSession

	try:
		with WorkerHeartbeatSession(
			worker_type="STAGE3_FALLBACK",
			queue_name="scheduled_stage3_fallback",
			role="CLOUD",
			worker_id=owner_id,
			job_id="stage3-fallback",
			persist_db=True,
		) as hb:
			missing_res = recover_missing_stage3_group_lanes(limit=100)
			lease_res = recover_expired_stage3_leases(limit=100)
			drained = drain_dependency_recompute_batch(limit=50)
			dlq_res = process_dlq_propagation_batch(worker_id=owner_id, batch_limit=50)
			enqueued = enqueue_stage3_worker_pass(
				enqueue_after_commit=False,
				deduplicate=True,
				require_enabled=True,
				raise_on_error=False,
			)
			inline_run = None
			if enqueued is None:
				from frappe.utils.background_jobs import get_job_status

				try:
					_ = get_job_status("jk_sync:stage3:dispatch:0")
				except Exception:
					inline_run = execute_stage3_worker_job(require_enabled=True, self_reenqueue=False)

			hb.record_success(
				"stage3-fallback",
				extra={
					"recovered_missing_lanes": len(missing_res.created_group_keys),
					"recovered_expired_groups": len(lease_res.recovered_groups),
					"enqueued_job": bool(enqueued),
				},
			)
			return {
				"skipped": False,
				"recovered_missing_lanes": len(missing_res.created_group_keys),
				"recovered_expired_groups": len(lease_res.recovered_groups),
				"recovered_expired_events": len(lease_res.recovered_events) + len(lease_res.orphan_events_recovered),
				"recompute_drained": len(drained.processed_events),
				"dlq_transitioned": len(dlq_res.transitioned_events),
				"enqueued_job": bool(enqueued),
				"inline_fallback": inline_run,
			}
	finally:
		release_runtime_lease("stage3_scheduler_fallback", owner_id, tok, fv)
