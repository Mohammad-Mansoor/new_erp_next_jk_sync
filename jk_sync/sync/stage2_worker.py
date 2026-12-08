"""Phase 2.2 (Step 5) — Stage 2 Failure Classification, Retry/DLQ Handling, Fenced Lease Renewal & Worker Pass.

Orchestrates Steps 1-4 cleanly without duplicating scheduling, dependency, or document logic:
1. Centralized, conservative failure classifier (``classify_stage2_failure``) inspecting real
   Frappe, PyMySQL, Phase 1B, Phase 1D, and Step 4 exception hierarchies.
2. Bounded exponential backoff with jitter (``Stage2RetryPolicy``, ``compute_stage2_retry_delay_seconds``)
   and fenced single-increment retry/DLQ transitions (``handle_claimed_stage2_event_failure``).
3. Direct reuse of Step 3 terminal DLQ primitives:
   - ``mark_claimed_event_dead_letter_and_enqueue_propagation()``
   - ``mark_anchor_dead_letter_in_tx()``
   - ``process_dlq_propagation_batch()``
4. Fenced inter-event batch lease renewal (``renew_stage2_batch_lease``) preserving global
   ``L3 (ascending event_id) -> L4`` lock order and refusing renewal for expired/reclaimed claims.
5. Bounded single-pass worker orchestration (``run_stage2_worker_pass``) with guaranteed ``finally``
   lease cleanup, independent-event error isolation, and zero background loop or RQ registration.
"""

from __future__ import annotations

import random
import re
import time
import traceback
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Callable

import frappe
import pymysql

from jk_sync.db.tx import (
	STAGE2_TIMEOUTS,
	FencingLostError,
	SyncTransactionBrokenError,
	SyncTransactionCommitError,
	execute_fenced_update,
	is_connection_lost_error,
	strict_sync_transaction,
)
from jk_sync.sync.dependencies import (
	drain_dependency_recompute_batch,
	mark_anchor_dead_letter_in_tx,
	mark_claimed_event_dead_letter_and_enqueue_propagation,
	process_dlq_propagation_batch,
)
from jk_sync.sync.stage2 import (
	DEFAULT_STAGE2_CLAIM_BATCH_SIZE,
	DEFAULT_STAGE2_MAX_RETRIES,
	STAGE2_CLAIM_IDLE_TX_TIMEOUT,
	STAGE2_CLAIM_MAX_STATEMENT_TIME,
	claim_next_stage2_batch,
	fenced_update_claimed_event_in_tx,
	lock_and_verify_claimed_event_in_tx,
	make_stage2_worker_id,
	release_stage2_worker_lease,
)
from jk_sync.sync.stage2_processor import (
	Stage2DocumentConflictError,
	Stage2PermanentError,
	Stage2RetryableDependencyError,
	Stage2RetryableError,
	process_claimed_stage2_event,
)
from jk_sync.sync.validators import MultiWarehouseNotAllowedError, WarehouseValidationError

try:
	import redis.exceptions as _redis_exc

	_REDIS_TRANSIENT_ERRORS: tuple[type[BaseException], ...] = (
		_redis_exc.ConnectionError,
		_redis_exc.TimeoutError,
		_redis_exc.BusyLoadingError,
	)
except Exception:  # pragma: no cover - optional dependency safety
	_REDIS_TRANSIENT_ERRORS = ()

# Failure classification dispositions
DISPOSITION_FENCING_LOST = "FENCING_LOST"
DISPOSITION_RETRYABLE = "RETRYABLE"
DISPOSITION_PERMANENT = "PERMANENT"

# Default bounded worker-pass and retry parameters
DEFAULT_RETRY_BASE_DELAY_SECONDS = 5.0
DEFAULT_RETRY_MIN_DELAY_SECONDS = 5.0
DEFAULT_RETRY_MAX_DELAY_SECONDS = 300.0
DEFAULT_RETRY_JITTER_RATIO = 0.2
DEFAULT_STAGE2_PASS_MAX_DURATION_SECONDS = 120.0
DEFAULT_DLQ_PROPAGATION_MAX_BATCHES = 4
DEFAULT_DLQ_PROPAGATION_MAX_EVENTS_PER_BATCH = 100
DEFAULT_ERROR_LOG_MAX_LEN = 2000

# MariaDB / MySQL errno sets
_DB_DEADLOCK_ERRNOS = frozenset({1213, 1020})  # ER_LOCK_DEADLOCK, ER_CHECKREAD
_DB_LOCK_TIMEOUT_ERRNOS = frozenset({1205})  # ER_LOCK_WAIT_TIMEOUT
_DB_STATEMENT_TIMEOUT_ERRNOS = frozenset({1969})  # ER_STATEMENT_TIMEOUT
_DB_IDLE_TX_TIMEOUT_ERRNOS = frozenset({4031})  # ER_CLIENT_INTERACTION_TIMEOUT / idle tx kill
_DB_READ_ONLY_ERRNOS = frozenset({1290, 1792})  # ER_OPTION_PREVENTS_STATEMENT, ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION
_DB_INFRA_CONN_ERRNOS = frozenset({1040, 1203, 2002, 2003, 2006, 2013, 2055})

# Redaction patterns preventing secrets/credentials from leaking into Inbox error_log
_AUTH_HEADER_RE = re.compile(
	r"(?i)(\bauthorization\b\s*[:=]\s*(?:bearer|token|basic)\s+)([^\s,;\"'}\]<>]+)"
)
_BEARER_TOKEN_RE = re.compile(r"(?i)\b((?:Bearer|token)\s+)([A-Za-z0-9._~+/=:-]{6,})")
_SECRET_KEY_VALUE_RE = re.compile(
	r"(?i)(\b(?:api[_-]?secret|api[_-]?key|password|passwd|pwd|secret|access[_-]?token|"
	r"auth[_-]?token|authorization|x-signature|signature|hmac)\b\s*[:=]\s*)"
	r"([^\s,;\"'}\]<>]+|\"[^\"]*\"|'[^']*')"
)
_LARGE_JSON_RE = re.compile(r"\{[^{}]{240,}\}")


@dataclass(frozen=True)
class Stage2FailureClassification:
	"""Structured output of the centralized Stage 2 exception classifier."""

	disposition: str  # "FENCING_LOST" | "RETRYABLE" | "PERMANENT"
	category: str
	error_code: str
	exception_type: str
	summary: str
	abort_worker_pass: bool = False
	is_unexpected: bool = False


@dataclass(frozen=True)
class Stage2RetryPolicy:
	"""Bounded exponential backoff with jitter and retry ceiling for Stage 2 failures."""

	max_retries: int = DEFAULT_STAGE2_MAX_RETRIES
	base_delay_seconds: float = DEFAULT_RETRY_BASE_DELAY_SECONDS
	min_delay_seconds: float = DEFAULT_RETRY_MIN_DELAY_SECONDS
	max_delay_seconds: float = DEFAULT_RETRY_MAX_DELAY_SECONDS
	jitter_ratio: float = DEFAULT_RETRY_JITTER_RATIO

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


DEFAULT_STAGE2_RETRY_POLICY = Stage2RetryPolicy()


@dataclass(frozen=True)
class Stage2FailureTransitionResult:
	"""Result of applying a fenced retry or dead-letter transition for one failed event."""

	event_id: str
	outcome: str  # "RETRY_SCHEDULED" | "DEAD_LETTER_PERMANENT" | "DEAD_LETTER_MAX_RETRIES" | "FENCING_LOST"
	classification: Stage2FailureClassification
	new_inbox_status: str | None
	new_fence_version: int | None
	retry_count: int | None
	next_retry_at: datetime | None
	dlq_propagation_enqueued: bool
	error_log_summary: str


@dataclass(frozen=True)
class Stage2LeaseRenewalResult:
	"""Outcome of a fenced inter-event batch lease renewal (L3 -> L4)."""

	worker_id: str
	claim_token: str
	new_lease_expires_at: datetime
	renewed_fences: dict[str, int]
	lost_events: tuple[str, ...]


@dataclass(frozen=True)
class Stage2EventPassRecord:
	"""Per-event summary recorded by ``run_stage2_worker_pass()``."""

	event_id: str
	outcome: str  # "COMPLETED" | "DEFERRED" | "BLOCKED" | "RETRY_SCHEDULED" | "DEAD_LETTER" | "FENCING_LOST" | "INFRA_ABORTED"
	new_inbox_status: str | None = None
	new_fence_version: int | None = None
	retry_count: int | None = None
	next_retry_at: datetime | None = None
	error_code: str | None = None
	error_category: str | None = None
	error_summary: str | None = None
	reconciliation_mode: str | None = None
	dlq_propagation_enqueued: bool = False


@dataclass(frozen=True)
class Stage2WorkerPassResult:
	"""Structured summary returned by one bounded ``run_stage2_worker_pass()`` execution."""

	worker_id: str
	branch_id: str | None
	claim_token: str | None
	claimed_count: int
	processed_count: int
	completed_count: int
	deferred_count: int
	blocked_count: int
	retried_count: int
	dead_lettered_count: int
	fencing_lost_count: int
	unexpected_error_count: int
	released_unprocessed_count: int
	lease_renewals: int
	recompute_drained_count: int
	dlq_propagation_batches_run: int
	dlq_propagation_transitioned_count: int
	worker_lease_released: bool
	stopped_due_to_time_budget: bool
	aborted_due_to_infra_error: bool
	aborted_due_to_lease_loss: bool
	events: tuple[Stage2EventPassRecord, ...]


# ---------------------------------------------------------------------------
# Internal helpers: timestamp sampling, errno inspection, diagnostic redaction
# ---------------------------------------------------------------------------


def _sample_ts(
	now: datetime | None,
	clock: Callable[[], datetime] | None,
) -> datetime:
	if clock is not None:
		return clock()
	if now is not None:
		return now
	return frappe.utils.now_datetime()


def _qualname(exc: BaseException) -> str:
	cls = type(exc)
	mod = getattr(cls, "__module__", "")
	if mod and mod != "builtins":
		return f"{mod}.{cls.__qualname__}"
	return cls.__qualname__


def _extract_mysql_errno(exc: BaseException, _depth: int = 0) -> int | None:
	"""Inspect PyMySQL error or chained cause/context for a numeric MariaDB errno."""
	if _depth > 6:
		return None
	if isinstance(exc, pymysql.MySQLError) and exc.args:
		code = exc.args[0]
		if isinstance(code, int):
			return code
	# Frappe wrappers like QueryDeadlockError(e) / QueryTimeoutError(e) store original pymysql error in args[0]
	if exc.args and isinstance(exc.args[0], BaseException) and exc.args[0] is not exc:
		nested = _extract_mysql_errno(exc.args[0], _depth + 1)
		if nested is not None:
			return nested
	cause = exc.__cause__ or exc.__context__
	if cause is not None and cause is not exc:
		return _extract_mysql_errno(cause, _depth + 1)
	return None


def _is_primary_key_duplicate(exc: BaseException) -> bool:
	"""Return True if a DuplicateEntryError / IntegrityError(1062) indicates a PK ``PRIMARY`` insert race."""
	text = " ".join(str(a) for a in getattr(exc, "args", ())) + " " + str(exc)
	upper = text.upper()
	if "PRIMARY" in upper:
		return True
	if isinstance(exc, frappe.DuplicateEntryError):
		# Frappe raises DuplicateEntryError(doctype, name, IntegrityError(1062, ...)) when PK collides
		for arg in exc.args:
			if isinstance(arg, pymysql.IntegrityError) and arg.args:
				if arg.args[0] == 1062 and "PRIMARY" in str(arg).upper():
					return True
	return False


def redact_sensitive_text(text: str, *, max_len: int = 1200) -> str:
	"""Strip credentials, tokens, secrets, and oversized embedded JSON payloads from diagnostic text."""
	if not text:
		return ""
	cleaned = _AUTH_HEADER_RE.sub(r"\1[REDACTED]", str(text))
	cleaned = _BEARER_TOKEN_RE.sub(r"\1[REDACTED]", cleaned)
	cleaned = _SECRET_KEY_VALUE_RE.sub(r"\1[REDACTED]", cleaned)
	cleaned = _LARGE_JSON_RE.sub("{[PAYLOAD_TRUNCATED]}", cleaned)
	cleaned = " ".join(cleaned.split())
	if len(cleaned) > max_len:
		cleaned = cleaned[: max_len - 3] + "..."
	return cleaned


def format_stage2_error_diagnostic(
	classification: Stage2FailureClassification,
	exc: BaseException,
	*,
	max_len: int = DEFAULT_ERROR_LOG_MAX_LEN,
) -> str:
	"""Build a bounded, redacted diagnostic string suitable for ``tabBranch Sync Inbox.error_log``."""
	header = (
		f"[{classification.disposition}:{classification.category}:{classification.error_code}] "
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


# ---------------------------------------------------------------------------
# 1. Centralized Conservative Failure Classifier
# ---------------------------------------------------------------------------


def classify_stage2_failure(exc: BaseException) -> Stage2FailureClassification:
	"""Classify a Stage 2 processing exception using explicit, inheritance-aware rules.

	Precedence guarantees:
	1. ``FencingLostError`` -> ``FENCING_LOST`` (stale worker MUST NOT retry or dead-letter).
	2. Explicit Step 4 exceptions (``Stage2RetryableDependencyError``, ``Stage2RetryableError``,
	   ``Stage2DocumentConflictError``, ``Stage2PermanentError``).
	3. Phase 1D permanent warehouse exceptions (``MultiWarehouseNotAllowedError``,
	   ``WarehouseValidationError``).
	4. Retryable DB contention/timeouts (deadlock 1213/1020, lock wait 1205, statement timeout 1969,
	   idle tx timeout 4031) and worker-wide DB/infra outages (read-only 1290/1792, connection lost,
	   ``InReadOnlyMode``, ``SessionStopped``).
	5. Retryable ``ValidationError`` subclasses (``QueueOverloaded``, ``RateLimitExceededError``,
	   ``TimestampMismatchError``, ``DocumentLockedError``, ``LinkValidationError`` excluding
	   ``CancelledLinkError``, ``DoesNotExistError``) — checked strictly BEFORE base ``ValidationError``.
	6. Permanent ``CancelledLinkError``, permission/auth errors, non-PK duplicate/integrity errors,
	   and remaining ``ValidationError`` / ``DataError`` business validation errors.
	7. Conservative fallback: unknown/unexpected exceptions are classified ``RETRYABLE``
	   (``UNEXPECTED_RETRYABLE``, ``is_unexpected=True``) so recoverable events are never destroyed
	   silently while ``max_retries`` bounds total attempts deterministically.
	"""
	exc_type = _qualname(exc)
	raw_msg = getattr(exc, "message", None) or str(exc) or exc_type
	summary = redact_sensitive_text(str(raw_msg))

	# 1. Fencing loss — special handling: never retry or dead-letter using stale ownership
	if isinstance(exc, FencingLostError):
		return Stage2FailureClassification(
			disposition=DISPOSITION_FENCING_LOST,
			category="FENCING_LOST",
			error_code="FENCING_LOST",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	# 2. Explicit Step 4 Stage 2 exception hierarchy
	if isinstance(exc, Stage2RetryableDependencyError):
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="MISSING_PREREQUISITE",
			error_code=exc.error_code or "MISSING_DEPENDENCY",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, Stage2RetryableError):
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="STAGE2_RETRYABLE",
			error_code=exc.error_code or "STAGE2_RETRYABLE",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, Stage2DocumentConflictError):
		return Stage2FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_CONFLICT",
			error_code=exc.error_code or "DOCUMENT_CONFLICT",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, Stage2PermanentError):
		return Stage2FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_PAYLOAD",
			error_code=exc.error_code or "STAGE2_PERMANENT",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	# 3. Phase 1D permanent single-warehouse validation errors (subclass frappe.ValidationError)
	if isinstance(exc, MultiWarehouseNotAllowedError):
		return Stage2FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_WAREHOUSE",
			error_code="MULTI_WAREHOUSE_NOT_ALLOWED",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, WarehouseValidationError):
		return Stage2FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_WAREHOUSE",
			error_code="WAREHOUSE_VALIDATION_ERROR",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	# 4. Database deadlocks, lock/statement timeouts, read-only mode, and connection loss
	mysql_errno = _extract_mysql_errno(exc)

	if isinstance(exc, frappe.QueryDeadlockError) or mysql_errno in _DB_DEADLOCK_ERRNOS:
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_DEADLOCK",
			error_code="DB_DEADLOCK",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, frappe.QueryTimeoutError) or mysql_errno in _DB_LOCK_TIMEOUT_ERRNOS:
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_LOCK_TIMEOUT",
			error_code="DB_LOCK_TIMEOUT",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if mysql_errno in _DB_STATEMENT_TIMEOUT_ERRNOS:
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_STATEMENT_TIMEOUT",
			error_code="DB_STATEMENT_TIMEOUT",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if mysql_errno in _DB_IDLE_TX_TIMEOUT_ERRNOS:
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_IDLE_TX_TIMEOUT",
			error_code="DB_IDLE_TX_TIMEOUT",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, frappe.InReadOnlyMode) or mysql_errno in _DB_READ_ONLY_ERRNOS:
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_READ_ONLY",
			error_code="DB_READ_ONLY",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=True,
		)

	if isinstance(exc, (frappe.SessionStopped, frappe.ImproperDBConfigurationError)):
		return Stage2FailureClassification(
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
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="DB_CONNECTION_LOST",
			error_code="DB_CONNECTION_LOST",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=True,
		)

	# 5. Temporary operational / concurrency / cache / prerequisite errors
	#    (MUST precede frappe.ValidationError because several of these subclass ValidationError!)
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
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="TEMPORARY_OPERATIONAL_ERROR",
			error_code="TEMPORARY_OPERATIONAL_ERROR",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, (frappe.TimestampMismatchError, frappe.DocumentLockedError)):
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="TRANSIENT_CONFLICT",
			error_code="TRANSIENT_DOCUMENT_CONFLICT",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, TimeoutError):
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="TIMEOUT",
			error_code="OPERATION_TIMEOUT",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if _REDIS_TRANSIENT_ERRORS and isinstance(exc, _REDIS_TRANSIENT_ERRORS):
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="CACHE_INFRASTRUCTURE_ERROR",
			error_code="CACHE_UNAVAILABLE",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	# CancelledLinkError subclasses LinkValidationError -> MUST be checked BEFORE LinkValidationError!
	if isinstance(exc, frappe.CancelledLinkError):
		return Stage2FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_DEPENDENCY",
			error_code="CANCELLED_LINK",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, (frappe.LinkValidationError, frappe.DoesNotExistError)):
		return Stage2FailureClassification(
			disposition=DISPOSITION_RETRYABLE,
			category="MISSING_PREREQUISITE",
			error_code="MISSING_LINKED_RECORD"
			if isinstance(exc, frappe.LinkValidationError)
			else "RECORD_NOT_FOUND",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	# 6. Permanent authorization, duplicate/integrity, and ERPNext business validation failures
	if isinstance(exc, (frappe.PermissionError, frappe.AuthenticationError, frappe.SecurityException)):
		return Stage2FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_PERMISSION",
			error_code="PERMISSION_DENIED",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, (frappe.DuplicateEntryError, frappe.NameError, pymysql.IntegrityError)):
		if _is_primary_key_duplicate(exc):
			# Concurrent PK insert race -> retry once so Step 4's existing-doc verification
			# either reconciles idempotently or raises Stage2DocumentConflictError (PERMANENT).
			return Stage2FailureClassification(
				disposition=DISPOSITION_RETRYABLE,
				category="TRANSIENT_CONFLICT",
				error_code="DUPLICATE_PK_RACE",
				exception_type=exc_type,
				summary=summary,
				abort_worker_pass=False,
			)
		return Stage2FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_CONFLICT",
			error_code="INTEGRITY_CONFLICT",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	if isinstance(exc, (frappe.ValidationError, frappe.FrappeTypeError, pymysql.DataError)):
		# Note: SyncTransactionCommitError does not inherit ValidationError, while
		# frappe.ImplicitCommitError does; treat ImplicitCommitError conservatively as unexpected.
		if isinstance(exc, frappe.ImplicitCommitError):
			return Stage2FailureClassification(
				disposition=DISPOSITION_RETRYABLE,
				category="UNEXPECTED_RETRYABLE",
				error_code="IMPLICIT_COMMIT_ERROR",
				exception_type=exc_type,
				summary=summary,
				abort_worker_pass=False,
				is_unexpected=True,
			)
		return Stage2FailureClassification(
			disposition=DISPOSITION_PERMANENT,
			category="PERMANENT_VALIDATION",
			error_code="VALIDATION_ERROR",
			exception_type=exc_type,
			summary=summary,
			abort_worker_pass=False,
		)

	# 7. Conservative fallback for unexpected/programming errors:
	#    Never silently treat as success or immediately destroy potentially recoverable events.
	#    Bounded retries (up to max_retries) preserve diagnostics and escalate to DEAD_LETTER
	#    if the failure persists.
	if isinstance(exc, SyncTransactionCommitError):
		err_code = "INNER_COMMIT_FORBIDDEN"
	else:
		err_code = "UNEXPECTED_ERROR"

	return Stage2FailureClassification(
		disposition=DISPOSITION_RETRYABLE,
		category="UNEXPECTED_RETRYABLE",
		error_code=err_code,
		exception_type=exc_type,
		summary=summary,
		abort_worker_pass=False,
		is_unexpected=True,
	)


# ---------------------------------------------------------------------------
# 2. Retry Backoff & Fenced Retry / DLQ Transitions
# ---------------------------------------------------------------------------


def compute_stage2_retry_delay_seconds(
	retry_attempt: int,
	*,
	policy: Stage2RetryPolicy = DEFAULT_STAGE2_RETRY_POLICY,
	rng: random.Random | None = None,
) -> float:
	"""Compute bounded exponential backoff with jitter strictly within ``[min_delay, max_delay]``."""
	attempt = max(1, int(retry_attempt))
	raw_delay = float(policy.base_delay_seconds) * (2 ** (attempt - 1))
	capped = min(float(policy.max_delay_seconds), raw_delay)

	if policy.jitter_ratio > 0:
		generator = rng if rng is not None else random
		jitter_factor = 1.0 + generator.uniform(-policy.jitter_ratio, policy.jitter_ratio)
		jittered = capped * jitter_factor
	else:
		jittered = capped

	return max(float(policy.min_delay_seconds), min(float(policy.max_delay_seconds), jittered))


def handle_claimed_stage2_event_failure(
	event_id: str,
	exc: BaseException,
	*,
	worker_id: str,
	claim_token: str,
	expected_fence_version: int,
	policy: Stage2RetryPolicy = DEFAULT_STAGE2_RETRY_POLICY,
	now: datetime | None = None,
	rng: random.Random | None = None,
) -> Stage2FailureTransitionResult:
	"""Classify ``exc`` and apply a fenced retry or terminal DLQ transition for one claimed event.

	Guarantees:
	- ``FencingLostError`` performs ZERO database writes (stale worker cannot overwrite state).
	- ``PERMANENT`` failures delegate directly to Step 3's
	  ``mark_claimed_event_dead_letter_and_enqueue_propagation()`` (atomic ``L3 -> L7 -> L10``).
	- ``RETRYABLE`` failures increment ``retry_count`` exactly once inside a fenced L3 transaction:
	  - Below ``policy.max_retries``: transition to ``STAGE2_RETRY_WAIT`` with bounded future
	    ``next_retry_at``, clear lease fields, bump ``fence_version += 1``, never touch L7/L10.
	  - At or above ``policy.max_retries``: atomically transition to ``DEAD_LETTER``, poison L7
	    anchor, and enqueue deduplicated L10 ``BLOCK`` via ``mark_anchor_dead_letter_in_tx()``
	    (strict ``L3 -> L7 -> L10`` lock order).
	- Duplicate or stale calls fail fencing cleanly and return ``outcome="FENCING_LOST"`` without
	  double-incrementing ``retry_count`` or duplicating L10 propagation rows.
	"""
	classification = classify_stage2_failure(exc)
	diag_text = format_stage2_error_diagnostic(classification, exc)

	if classification.is_unexpected:
		frappe.logger("jk_sync").error(
			"Stage 2 unexpected failure on event %s (worker=%s): %s",
			event_id,
			worker_id,
			diag_text,
		)

	if classification.disposition == DISPOSITION_FENCING_LOST:
		return Stage2FailureTransitionResult(
			event_id=event_id,
			outcome="FENCING_LOST",
			classification=classification,
			new_inbox_status=None,
			new_fence_version=None,
			retry_count=None,
			next_retry_at=None,
			dlq_propagation_enqueued=False,
			error_log_summary=diag_text,
		)

	ts = now or frappe.utils.now_datetime()

	# Permanent failure path -> reuse Step 3's atomic L3 -> L7 -> L10 helper directly
	if classification.disposition == DISPOSITION_PERMANENT:
		try:
			new_fence, dlq_enqueued = mark_claimed_event_dead_letter_and_enqueue_propagation(
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_fence_version=expected_fence_version,
				error_message=diag_text,
				failed_stage="STAGE2",
				now=ts,
			)
		except FencingLostError:
			return Stage2FailureTransitionResult(
				event_id=event_id,
				outcome="FENCING_LOST",
				classification=classification,
				new_inbox_status=None,
				new_fence_version=None,
				retry_count=None,
				next_retry_at=None,
				dlq_propagation_enqueued=False,
				error_log_summary=diag_text,
			)

		current_retry = frappe.db.get_value("Branch Sync Inbox", event_id, "retry_count")
		return Stage2FailureTransitionResult(
			event_id=event_id,
			outcome="DEAD_LETTER_PERMANENT",
			classification=classification,
			new_inbox_status="DEAD_LETTER",
			new_fence_version=new_fence,
			retry_count=int(current_retry or 0),
			next_retry_at=None,
			dlq_propagation_enqueued=bool(dlq_enqueued),
			error_log_summary=diag_text,
		)

	# Retryable failure path (including conservative UNEXPECTED_RETRYABLE)
	try:
		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		else:
			frappe.db.rollback()

		from jk_sync.sync.runtime_locks import append_error_history, redact_sensitive_text
		from jk_sync.sync.status_feed import append_status_changes_in_tx

		with strict_sync_transaction(
			timeout_profile=STAGE2_TIMEOUTS,
			forbid_inner_commit=True,
		):
			inbox_row = lock_and_verify_claimed_event_in_tx(
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_fence_version=expected_fence_version,
				now=ts,
			)

			next_retry_count = int(inbox_row.get("retry_count") or 0) + 1
			short_summary = redact_sensitive_text(diag_text, max_len=350)
			if next_retry_count >= policy.max_retries:
				exhausted_diag = (
					f"[MAX_RETRIES_EXHAUSTED:{next_retry_count}/{policy.max_retries}] {diag_text}"
				)[:4000]
				exhausted_sum = redact_sensitive_text(exhausted_diag, max_len=350)
				new_hist = append_error_history(
					inbox_row.get("error_history"),
					ts=ts,
					action="STAGE2_DEAD_LETTER_MAX_RETRIES",
					prev_status="STAGE2_PROCESSING",
					new_status="DEAD_LETTER",
					error_category=classification.category,
					actor=worker_id,
					summary=exhausted_sum,
				)
				new_fence = fenced_update_claimed_event_in_tx(
					event_id,
					worker_id=worker_id,
					claim_token=claim_token,
					expected_fence_version=expected_fence_version,
					updates={
						"status": "DEAD_LETTER",
						"retry_count": next_retry_count,
						"next_retry_at": None,
						"failed_stage": "STAGE2",
						"error_category": str(classification.category or "MAX_RETRIES")[:64],
						"last_error_summary": exhausted_sum,
						"last_attempt_at": ts,
						"error_history": new_hist,
						"error_log": exhausted_diag,
					},
					now=ts,
					clear_lease_fields=True,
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
							"prev_status": "STAGE2_PROCESSING",
							"status": "DEAD_LETTER",
							"error_summary": exhausted_sum,
							"changed_at": ts,
						}
					],
					now=ts,
				)

				return Stage2FailureTransitionResult(
					event_id=event_id,
					outcome="DEAD_LETTER_MAX_RETRIES",
					classification=classification,
					new_inbox_status="DEAD_LETTER",
					new_fence_version=new_fence,
					retry_count=next_retry_count,
					next_retry_at=None,
					dlq_propagation_enqueued=bool(dlq_enqueued),
					error_log_summary=exhausted_diag,
				)

			delay_seconds = compute_stage2_retry_delay_seconds(
				next_retry_count,
				policy=policy,
				rng=rng,
			)
			next_retry_at = ts + timedelta(seconds=delay_seconds)
			new_hist = append_error_history(
				inbox_row.get("error_history"),
				ts=ts,
				action="STAGE2_RETRY_SCHEDULED",
				prev_status="STAGE2_PROCESSING",
				new_status="STAGE2_RETRY_WAIT",
				error_category=classification.category,
				actor=worker_id,
				summary=short_summary,
			)
			new_fence = fenced_update_claimed_event_in_tx(
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_fence_version=expected_fence_version,
				updates={
					"status": "STAGE2_RETRY_WAIT",
					"retry_count": next_retry_count,
					"next_retry_at": next_retry_at,
					"failed_stage": "STAGE2",
					"error_category": str(classification.category or "RETRYABLE")[:64],
					"last_error_summary": short_summary,
					"last_attempt_at": ts,
					"error_history": new_hist,
					"error_log": diag_text[:4000],
				},
				now=ts,
				clear_lease_fields=True,
			)

			append_status_changes_in_tx(
				[
					{
						"branch_id": inbox_row["branch_id"],
						"event_id": event_id,
						"prev_status": "STAGE2_PROCESSING",
						"status": "STAGE2_RETRY_WAIT",
						"error_summary": short_summary,
						"changed_at": ts,
					}
				],
				now=ts,
			)

			return Stage2FailureTransitionResult(
				event_id=event_id,
				outcome="RETRY_SCHEDULED",
				classification=classification,
				new_inbox_status="STAGE2_RETRY_WAIT",
				new_fence_version=new_fence,
				retry_count=next_retry_count,
				next_retry_at=next_retry_at,
				dlq_propagation_enqueued=False,
				error_log_summary=diag_text,
			)

	except FencingLostError:
		return Stage2FailureTransitionResult(
			event_id=event_id,
			outcome="FENCING_LOST",
			classification=classification,
			new_inbox_status=None,
			new_fence_version=None,
			retry_count=None,
			next_retry_at=None,
			dlq_propagation_enqueued=False,
			error_log_summary=diag_text,
		)


# ---------------------------------------------------------------------------
# 3. Fenced Inter-Event Batch Lease Renewal & Unprocessed Release
# ---------------------------------------------------------------------------


def renew_stage2_batch_lease(
	*,
	worker_id: str,
	claim_token: str,
	event_fences: dict[str, int],
	lease_ttl_seconds: int = STAGE2_TIMEOUTS.lease_ttl,
	now: datetime | None = None,
) -> Stage2LeaseRenewalResult:
	"""Extend lease expiry atomically for still-owned pending events and the L4 worker slot.

	Strict lock order: ``L3 (tabBranch Sync Inbox PK in ascending event_id order) ->
	L4 (jk_sync_stage2_worker_lease PK)``.

	Fencing guarantees:
	- Every renewed L3 event must still satisfy ``status='STAGE2_PROCESSING'``, ``locked_by``,
	  ``claim_token``, ``fence_version``, AND ``lease_expires_at > now`` (an already-expired
	  or recovered claim can NEVER be renewed!).
	- Each renewed L3 event bumps ``fence_version = fence_version + 1`` and returns its updated
	  fence version in ``renewed_fences``.
	- L4 ``jk_sync_stage2_worker_lease`` must also still have ``lease_expires_at > now``;
	  otherwise ``FencingLostError`` rolls back all L3 updates atomically.
	"""
	if int(lease_ttl_seconds) < 1:
		raise ValueError(f"lease_ttl_seconds must be >= 1, got {lease_ttl_seconds}")
	if not event_fences:
		raise ValueError("event_fences must be non-empty")

	ts = now or frappe.utils.now_datetime()
	new_expires_at = ts + timedelta(seconds=int(lease_ttl_seconds))
	renewed: dict[str, int] = {}
	lost: list[str] = []

	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE2_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE2_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		# L3: verify and extend pending events in strictly ascending event_id order
		for eid in sorted(event_fences.keys()):
			expected_fence = int(event_fences[eid])
			try:
				lock_and_verify_claimed_event_in_tx(
					eid,
					worker_id=worker_id,
					claim_token=claim_token,
					expected_fence_version=expected_fence,
					now=ts,
				)
				new_fence = fenced_update_claimed_event_in_tx(
					eid,
					worker_id=worker_id,
					claim_token=claim_token,
					expected_fence_version=expected_fence,
					updates={"lease_expires_at": new_expires_at},
					now=ts,
					clear_lease_fields=False,
				)
				renewed[eid] = new_fence
			except FencingLostError:
				lost.append(eid)

		if not renewed:
			raise FencingLostError(
				expected_rows=len(event_fences),
				actual_rows=0,
				context=f"stage2_lease_renew_all_lost:{worker_id}",
			)

		# L4: verify worker slot is still live & unexpired and extend atomically
		execute_fenced_update(
			"""
			UPDATE `jk_sync_stage2_worker_lease`
			SET `lease_expires_at` = %s
			WHERE `worker_id` = %s
				AND `claim_token` = %s
				AND `lease_expires_at` > %s
			""",
			(new_expires_at, worker_id, claim_token, ts),
			expected_rows=1,
			context=f"stage2_renew_worker_lease:{worker_id}",
		)

	return Stage2LeaseRenewalResult(
		worker_id=worker_id,
		claim_token=claim_token,
		new_lease_expires_at=new_expires_at,
		renewed_fences=renewed,
		lost_events=tuple(lost),
	)


def release_unprocessed_stage2_events(
	*,
	worker_id: str,
	claim_token: str,
	event_fences: dict[str, int],
	now: datetime | None = None,
) -> int:
	"""Cleanly release unattempted claimed events back to ready status without incrementing retries.

	Used when a bounded worker pass reaches its time budget (or aborts due to a worker-wide
	infrastructure failure) before starting remaining events in its batch, so unattempted events
	are immediately claimable on the next pass without waiting for lease expiry or losing a retry.
	"""
	if not event_fences:
		return 0

	ts = now or frappe.utils.now_datetime()
	released = 0

	if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
		frappe.db.connect()
	else:
		frappe.db.rollback()

	with strict_sync_transaction(
		max_statement_time=STAGE2_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE2_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		for eid in sorted(event_fences.keys()):
			expected_fence = int(event_fences[eid])
			try:
				row = lock_and_verify_claimed_event_in_tx(
					eid,
					worker_id=worker_id,
					claim_token=claim_token,
					expected_fence_version=expected_fence,
					now=ts,
				)
				prior_retries = int(row.get("retry_count") or 0)
				restored_status = "STAGE2_RETRY_WAIT" if prior_retries > 0 else "RECEIVED"
				updates: dict[str, Any] = {"status": restored_status}
				if prior_retries > 0:
					updates["next_retry_at"] = ts
				fenced_update_claimed_event_in_tx(
					eid,
					worker_id=worker_id,
					claim_token=claim_token,
					expected_fence_version=expected_fence,
					updates=updates,
					now=ts,
					clear_lease_fields=True,
				)
				released += 1
			except FencingLostError:
				continue

	return released


# ---------------------------------------------------------------------------
# 4. Bounded Stage 2 Worker Pass
# ---------------------------------------------------------------------------


def run_stage2_worker_pass(
	*,
	worker_id: str | None = None,
	batch_size: int = DEFAULT_STAGE2_CLAIM_BATCH_SIZE,
	lease_ttl_seconds: int = STAGE2_TIMEOUTS.lease_ttl,
	max_duration_seconds: float | None = DEFAULT_STAGE2_PASS_MAX_DURATION_SECONDS,
	renew_threshold_seconds: float | None = None,
	retry_policy: Stage2RetryPolicy | None = None,
	allow_overflow: bool = True,
	purge_expired_leases: bool = True,
	branch_ids: list[str] | tuple[str, ...] | None = None,
	drain_recompute: bool = True,
	propagate_dlq: bool = True,
	dlq_propagation_max_batches: int = DEFAULT_DLQ_PROPAGATION_MAX_BATCHES,
	dlq_max_events_per_batch: int = DEFAULT_DLQ_PROPAGATION_MAX_EVENTS_PER_BATCH,
	now: datetime | None = None,
	clock: Callable[[], datetime] | None = None,
	rng: random.Random | None = None,
) -> Stage2WorkerPassResult:
	"""Execute one bounded Stage 2 worker pass: claim -> process -> classify/retry/DLQ -> release.

	Design invariants:
	- Strictly bounded: claims at most one micro-batch (``<= batch_size`` events) and stops before
	  starting another event once ``max_duration_seconds`` is reached (no unbounded polling loop).
	- Zero DB locks held between events; each event runs in its own fenced Step 4 transaction.
	- Inter-event fenced lease renewal (``L3 -> L4``) extends remaining batch ownership only when
	  still validly owned and unexpired (``lease_expires_at > now``).
	- One event failure does NOT stop independent events in the same batch unless the classifier
	  flags ``abort_worker_pass=True`` (worker-wide infrastructure/DB outage).
	- ``finally`` always releases unattempted events (best-effort) and deletes the worker's L4
	  branch lease via ``release_stage2_worker_lease()``.
	"""
	if int(batch_size) < 1:
		raise ValueError(f"batch_size must be >= 1, got {batch_size}")
	if int(lease_ttl_seconds) < 1:
		raise ValueError(f"lease_ttl_seconds must be >= 1, got {lease_ttl_seconds}")
	if max_duration_seconds is not None and float(max_duration_seconds) <= 0:
		raise ValueError(f"max_duration_seconds must be > 0 or None, got {max_duration_seconds}")
	if int(dlq_propagation_max_batches) < 0:
		raise ValueError(f"dlq_propagation_max_batches must be >= 0, got {dlq_propagation_max_batches}")

	effective_worker_id = (worker_id or make_stage2_worker_id()).strip()
	effective_policy = retry_policy or DEFAULT_STAGE2_RETRY_POLICY
	effective_renew_threshold = (
		float(renew_threshold_seconds)
		if renew_threshold_seconds is not None
		else max(float(lease_ttl_seconds) * 0.4, 1.0)
	)

	started_at = _sample_ts(now, clock)
	mono_start = time.monotonic()

	def _budget_exceeded(current_ts: datetime) -> bool:
		if max_duration_seconds is None:
			return False
		if (time.monotonic() - mono_start) >= float(max_duration_seconds):
			return True
		if (current_ts - started_at).total_seconds() >= float(max_duration_seconds):
			return True
		return False

	# 1. Claim one bounded fair branch micro-batch
	batch = claim_next_stage2_batch(
		worker_id=effective_worker_id,
		batch_size=batch_size,
		lease_ttl_seconds=lease_ttl_seconds,
		now=started_at,
		allow_overflow=allow_overflow,
		purge_expired_leases=purge_expired_leases,
		branch_ids=branch_ids,
	)
	if batch is None or not batch.events:
		return Stage2WorkerPassResult(
			worker_id=effective_worker_id,
			branch_id=None,
			claim_token=None,
			claimed_count=0,
			processed_count=0,
			completed_count=0,
			deferred_count=0,
			blocked_count=0,
			retried_count=0,
			dead_lettered_count=0,
			fencing_lost_count=0,
			unexpected_error_count=0,
			released_unprocessed_count=0,
			lease_renewals=0,
			recompute_drained_count=0,
			dlq_propagation_batches_run=0,
			dlq_propagation_transitioned_count=0,
			worker_lease_released=True,
			stopped_due_to_time_budget=False,
			aborted_due_to_infra_error=False,
			aborted_due_to_lease_loss=False,
			events=(),
		)

	records: list[Stage2EventPassRecord] = []
	completed_count = 0
	deferred_count = 0
	blocked_count = 0
	retried_count = 0
	dead_lettered_count = 0
	fencing_lost_count = 0
	unexpected_error_count = 0
	released_unprocessed_count = 0
	lease_renewals = 0
	stopped_due_to_time_budget = False
	aborted_due_to_infra_error = False
	aborted_due_to_lease_loss = False
	worker_lease_released = False

	recompute_events: set[str] = set()
	dlq_propagation_needed = False

	event_fences: dict[str, int] = {ev.event_id: int(ev.fence_version) for ev in batch.events}
	current_lease_expires_at = batch.lease_expires_at
	unattempted_start_idx = 0

	try:
		for idx, ev in enumerate(batch.events):
			check_ts = _sample_ts(now, clock)

			# Respect configured time bound before launching the next event
			if idx > 0 and _budget_exceeded(check_ts):
				stopped_due_to_time_budget = True
				break

			# Check remaining lease time before starting this event
			remaining_lease = (current_lease_expires_at - check_ts).total_seconds()
			if remaining_lease <= 0:
				aborted_due_to_lease_loss = True
				break

			# Safe inter-event fenced lease renewal when remaining lease drops below threshold
			if idx > 0 and remaining_lease <= effective_renew_threshold:
				pending_fences = {
					e.event_id: event_fences[e.event_id]
					for e in batch.events[idx:]
					if e.event_id in event_fences
				}
				if not pending_fences:
					aborted_due_to_lease_loss = True
					break
				try:
					renew_res = renew_stage2_batch_lease(
						worker_id=effective_worker_id,
						claim_token=batch.claim_token,
						event_fences=pending_fences,
						lease_ttl_seconds=lease_ttl_seconds,
						now=check_ts,
					)
					event_fences.update(renew_res.renewed_fences)
					for lost_eid in renew_res.lost_events:
						event_fences.pop(lost_eid, None)
					current_lease_expires_at = renew_res.new_lease_expires_at
					lease_renewals += 1
				except FencingLostError:
					aborted_due_to_lease_loss = True
					break

			if ev.event_id not in event_fences:
				unattempted_start_idx = idx + 1
				fencing_lost_count += 1
				records.append(
					Stage2EventPassRecord(
						event_id=ev.event_id,
						outcome="FENCING_LOST",
						error_code="FENCING_LOST",
						error_category="FENCING_LOST",
						error_summary="Event lost ownership before processing.",
					)
				)
				continue

			expected_fence = event_fences[ev.event_id]
			unattempted_start_idx = idx + 1

			# 2. Execute Step 4 fenced dependency gate + ERPNext document processing
			try:
				proc_res = process_claimed_stage2_event(
					ev.event_id,
					worker_id=effective_worker_id,
					claim_token=batch.claim_token,
					expected_fence_version=expected_fence,
					now=now,
					clock=clock,
					auto_defer_missing_dependencies=True,
				)
			except Exception as exc:
				# 3. Centralized failure classification + fenced retry or DLQ transition
				fail_ts = _sample_ts(now, clock)
				try:
					fail_res = handle_claimed_stage2_event_failure(
						ev.event_id,
						exc,
						worker_id=effective_worker_id,
						claim_token=batch.claim_token,
						expected_fence_version=expected_fence,
						policy=effective_policy,
						now=fail_ts,
						rng=rng,
					)
				except Exception as transition_exc:
					# Database unreachable even for recording retry/DLQ; abort pass safely
					# and let lease expiry recovery handle the event once DB recovers.
					cls_orig = classify_stage2_failure(exc)
					aborted_due_to_infra_error = True
					records.append(
						Stage2EventPassRecord(
							event_id=ev.event_id,
							outcome="INFRA_ABORTED",
							error_code=cls_orig.error_code,
							error_category=cls_orig.category,
							error_summary=redact_sensitive_text(
								f"{cls_orig.summary} (transition failed: {transition_exc})"
							),
						)
					)
					break

				if fail_res.classification.is_unexpected:
					unexpected_error_count += 1

				if fail_res.outcome == "FENCING_LOST":
					fencing_lost_count += 1
					records.append(
						Stage2EventPassRecord(
							event_id=ev.event_id,
							outcome="FENCING_LOST",
							error_code=fail_res.classification.error_code,
							error_category=fail_res.classification.category,
							error_summary=fail_res.error_log_summary,
						)
					)
					# If batch lease itself is now expired, stop without futile work on later events
					if current_lease_expires_at <= _sample_ts(now, clock):
						aborted_due_to_lease_loss = True
						break
					continue

				if fail_res.outcome == "RETRY_SCHEDULED":
					retried_count += 1
					records.append(
						Stage2EventPassRecord(
							event_id=ev.event_id,
							outcome="RETRY_SCHEDULED",
							new_inbox_status=fail_res.new_inbox_status,
							new_fence_version=fail_res.new_fence_version,
							retry_count=fail_res.retry_count,
							next_retry_at=fail_res.next_retry_at,
							error_code=fail_res.classification.error_code,
							error_category=fail_res.classification.category,
							error_summary=fail_res.error_log_summary,
						)
					)
				else:
					dead_lettered_count += 1
					if fail_res.dlq_propagation_enqueued:
						dlq_propagation_needed = True
					records.append(
						Stage2EventPassRecord(
							event_id=ev.event_id,
							outcome="DEAD_LETTER",
							new_inbox_status=fail_res.new_inbox_status,
							new_fence_version=fail_res.new_fence_version,
							retry_count=fail_res.retry_count,
							next_retry_at=None,
							error_code=fail_res.classification.error_code,
							error_category=fail_res.classification.category,
							error_summary=fail_res.error_log_summary,
							dlq_propagation_enqueued=fail_res.dlq_propagation_enqueued,
						)
					)

				if fail_res.classification.abort_worker_pass:
					aborted_due_to_infra_error = True
					break
				continue

			# Normal Step 4 outcome (COMPLETED / DEFERRED / BLOCKED)
			if proc_res.outcome == "COMPLETED":
				completed_count += 1
				if proc_res.enqueued_recompute_events:
					recompute_events.update(proc_res.enqueued_recompute_events)
				records.append(
					Stage2EventPassRecord(
						event_id=ev.event_id,
						outcome="COMPLETED",
						new_inbox_status=proc_res.new_inbox_status,
						new_fence_version=proc_res.new_fence_version,
						reconciliation_mode=proc_res.reconciliation_mode,
					)
				)
			elif proc_res.outcome == "DEFERRED":
				deferred_count += 1
				records.append(
					Stage2EventPassRecord(
						event_id=ev.event_id,
						outcome="DEFERRED",
						new_inbox_status=proc_res.new_inbox_status,
						new_fence_version=proc_res.new_fence_version,
					)
				)
			else:
				blocked_count += 1
				dlq_propagation_needed = True
				records.append(
					Stage2EventPassRecord(
						event_id=ev.event_id,
						outcome="BLOCKED",
						new_inbox_status=proc_res.new_inbox_status,
						new_fence_version=proc_res.new_fence_version,
					)
				)

	finally:
		# Best-effort release of any unattempted events left in batch (e.g. time-budget cutoff)
		if unattempted_start_idx < len(batch.events) and not aborted_due_to_lease_loss:
			remaining_map = {
				e.event_id: event_fences[e.event_id]
				for e in batch.events[unattempted_start_idx:]
				if e.event_id in event_fences
			}
			if remaining_map:
				try:
					released_unprocessed_count = release_unprocessed_stage2_events(
						worker_id=effective_worker_id,
						claim_token=batch.claim_token,
						event_fences=remaining_map,
						now=_sample_ts(now, clock),
					)
				except Exception:
					pass

		# Always release the L4 Stage 2 worker lease cleanly
		try:
			if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
				frappe.db.connect()
			release_stage2_worker_lease(effective_worker_id, batch.claim_token)
			worker_lease_released = True
		except Exception:
			worker_lease_released = False

	# 4. Bounded post-pass maintenance (strictly outside batch locks, respecting time budget)
	_post_pass_transient_errors = (
		frappe.QueryDeadlockError,
		frappe.QueryTimeoutError,
		pymysql.MySQLError,
		FencingLostError,
		SyncTransactionBrokenError,
	)

	recompute_drained_count = 0
	if drain_recompute and recompute_events and not aborted_due_to_infra_error:
		post_ts = _sample_ts(now, clock)
		if not _budget_exceeded(post_ts):
			try:
				drain_res = drain_dependency_recompute_batch(
					limit=max(len(recompute_events), 10),
					now=post_ts,
					event_ids_filter=sorted(recompute_events),
				)
				recompute_drained_count = len(drain_res.processed_events)
			except _post_pass_transient_errors:
				pass

	dlq_batches_run = 0
	dlq_transitioned_count = 0
	if (
		propagate_dlq
		and dlq_propagation_needed
		and dlq_propagation_max_batches > 0
		and not aborted_due_to_infra_error
	):
		for _ in range(int(dlq_propagation_max_batches)):
			prop_ts = _sample_ts(now, clock)
			if _budget_exceeded(prop_ts):
				break
			try:
				prop_res = process_dlq_propagation_batch(
					worker_id=effective_worker_id,
					batch_limit=dlq_max_events_per_batch,
					now=prop_ts,
				)
			except _post_pass_transient_errors:
				break
			if not prop_res.acquired_runner_lock or prop_res.task_id is None:
				break
			dlq_batches_run += 1
			dlq_transitioned_count += len(prop_res.transitioned_events)

	# Auto-dispatch Stage 3 when any POS Invoice reached STAGE2_DONE (commit already durable)
	if any(
		ev.outcome == "COMPLETED" and ev.new_inbox_status == "STAGE2_DONE"
		for ev in records
	):
		try:
			from jk_sync.sync.stage3_worker import enqueue_stage3_worker_pass

			enqueue_stage3_worker_pass(
				enqueue_after_commit=False,
				deduplicate=True,
				require_enabled=True,
				raise_on_error=False,
			)
		except Exception:
			frappe.logger("jk_sync").warning(
				"Stage 2 post-pass Stage 3 dispatch failed cleanly; fallback cron sweep will recover",
				exc_info=True,
			)

	return Stage2WorkerPassResult(
		worker_id=effective_worker_id,
		branch_id=batch.branch_id,
		claim_token=batch.claim_token,
		claimed_count=len(batch.events),
		processed_count=len(records),
		completed_count=completed_count,
		deferred_count=deferred_count,
		blocked_count=blocked_count,
		retried_count=retried_count,
		dead_lettered_count=dead_lettered_count,
		fencing_lost_count=fencing_lost_count,
		unexpected_error_count=unexpected_error_count,
		released_unprocessed_count=released_unprocessed_count,
		lease_renewals=lease_renewals,
		recompute_drained_count=recompute_drained_count,
		dlq_propagation_batches_run=dlq_batches_run,
		dlq_propagation_transitioned_count=dlq_transitioned_count,
		worker_lease_released=worker_lease_released,
		stopped_due_to_time_budget=stopped_due_to_time_budget,
		aborted_due_to_infra_error=aborted_due_to_infra_error,
		aborted_due_to_lease_loss=aborted_due_to_lease_loss,
		events=tuple(records),
	)


# ---------------------------------------------------------------------------
# 5. Minimal RQ Worker Job Adapter (Bounded Single-Pass Execution)
# ---------------------------------------------------------------------------

STAGE2_DEFAULT_RQ_QUEUE = "jk_sync_stage2"
STAGE2_RQ_JOB_METHOD = "jk_sync.sync.stage2_worker.execute_stage2_worker_job"


def _is_stage2_cloud_worker_enabled() -> bool:
	"""Return True only when this site is explicitly configured as a Cloud Sync v2 server."""
	cfg = frappe.get_single("Branch Sync Config")
	return bool(int(getattr(cfg, "is_cloud", 0) or 0) == 1 and int(getattr(cfg, "sync_v2_enabled", 0) or 0) == 1)


def serialize_stage2_worker_pass_result(result: Stage2WorkerPassResult) -> dict[str, Any]:
	"""Convert ``Stage2WorkerPassResult`` into a JSON/RQ-serializable dictionary summary."""
	return {
		"skipped": False,
		"worker_id": result.worker_id,
		"branch_id": result.branch_id,
		"claim_token": result.claim_token,
		"claimed_count": result.claimed_count,
		"processed_count": result.processed_count,
		"completed_count": result.completed_count,
		"deferred_count": result.deferred_count,
		"blocked_count": result.blocked_count,
		"retried_count": result.retried_count,
		"dead_lettered_count": result.dead_lettered_count,
		"fencing_lost_count": result.fencing_lost_count,
		"unexpected_error_count": result.unexpected_error_count,
		"released_unprocessed_count": result.released_unprocessed_count,
		"lease_renewals": result.lease_renewals,
		"recompute_drained_count": result.recompute_drained_count,
		"dlq_propagation_batches_run": result.dlq_propagation_batches_run,
		"dlq_propagation_transitioned_count": result.dlq_propagation_transitioned_count,
		"worker_lease_released": result.worker_lease_released,
		"stopped_due_to_time_budget": result.stopped_due_to_time_budget,
		"aborted_due_to_infra_error": result.aborted_due_to_infra_error,
		"aborted_due_to_lease_loss": result.aborted_due_to_lease_loss,
		"events": [
			{
				"event_id": ev.event_id,
				"outcome": ev.outcome,
				"new_inbox_status": ev.new_inbox_status,
				"new_fence_version": ev.new_fence_version,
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


DEFAULT_STAGE2_JOB_MAX_ROUNDS = 12


def _has_ready_stage2_work(
	*,
	branch_ids: list[str] | tuple[str, ...] | None = None,
	now: datetime | None = None,
) -> bool:
	"""Return True if any Stage 2 event (`RECEIVED` or due `STAGE2_RETRY_WAIT`) is claimable now."""
	ts = now or frappe.utils.now_datetime()
	extra_sql = ""
	params: list[Any] = [ts]
	if branch_ids is not None:
		clean_branches = tuple(b for b in branch_ids if b)
		if not clean_branches:
			return False
		extra_sql = " AND `branch_id` IN %s"
		params.append(clean_branches)

	rows = frappe.db.sql(
		f"""
		SELECT 1
		FROM `tabBranch Sync Inbox` USE INDEX (idx_inbox_s2_branches)
		WHERE `status` IN ('RECEIVED', 'STAGE2_RETRY_WAIT')
		  AND `unmet_stage2_deps` = 0
		  AND (`next_retry_at` IS NULL OR `next_retry_at` <= %s)
		  {extra_sql}
		LIMIT 1
		""",
		tuple(params),
	)
	return bool(rows)


def execute_stage2_worker_job(
	*,
	worker_id: str | None = None,
	batch_size: int = DEFAULT_STAGE2_CLAIM_BATCH_SIZE,
	lease_ttl_seconds: int = STAGE2_TIMEOUTS.lease_ttl,
	max_duration_seconds: float | None = DEFAULT_STAGE2_PASS_MAX_DURATION_SECONDS,
	allow_overflow: bool = True,
	purge_expired_leases: bool = True,
	branch_ids: list[str] | tuple[str, ...] | None = None,
	drain_recompute: bool = True,
	propagate_dlq: bool = True,
	dlq_propagation_max_batches: int = DEFAULT_DLQ_PROPAGATION_MAX_BATCHES,
	max_rounds: int = DEFAULT_STAGE2_JOB_MAX_ROUNDS,
	self_reenqueue: bool = True,
	require_enabled: bool = True,
) -> dict[str, Any]:
	"""RQ-executable bounded multi-round Stage 2 job adapter with clean continuation."""
	if require_enabled and not _is_stage2_cloud_worker_enabled():
		return {
			"skipped": True,
			"reason": "SYNC_V2_DISABLED_OR_NOT_CLOUD",
			"claimed_count": 0,
			"processed_count": 0,
		}

	effective_max_duration = max_duration_seconds
	if effective_max_duration is not None:
		max_safe_budget = float(STAGE2_TIMEOUTS.rq_job_timeout) - 15.0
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
		"purged_expired_leases_count": 0,
		"released_unprocessed_count": 0,
		"recompute_drained_count": 0,
		"dlq_batches_run": 0,
		"dlq_transitioned_count": 0,
	}
	stopped_due_to_time_budget = False
	aborted_due_to_infra_error = False
	aborted_due_to_lease_loss = False
	rounds_run = 0

	with WorkerHeartbeatSession(
		worker_type="STAGE2_RQ",
		queue_name="jk_sync_stage2",
		role="CLOUD",
		worker_id=worker_id,
		job_id="stage2_worker_job",
	) as hb:
		for round_idx in range(rounds_limit):
			remaining_budget = effective_max_duration
			if effective_max_duration is not None:
				elapsed = time.monotonic() - job_start_mono
				remaining_budget = float(effective_max_duration) - elapsed
				if remaining_budget <= 1.0:
					stopped_due_to_time_budget = True
					break

			hb.set_busy(job_id=f"stage2_round_{round_idx + 1}")
			round_start_mono = time.monotonic()
			result = run_stage2_worker_pass(
				worker_id=worker_id,
				batch_size=batch_size,
				lease_ttl_seconds=lease_ttl_seconds,
				max_duration_seconds=remaining_budget,
				allow_overflow=allow_overflow,
				purge_expired_leases=(purge_expired_leases if round_idx == 0 else False),
				branch_ids=branch_ids,
				drain_recompute=drain_recompute,
				propagate_dlq=propagate_dlq,
				dlq_propagation_max_batches=dlq_propagation_max_batches,
			)
			round_ms = int((time.monotonic() - round_start_mono) * 1000)
			rounds_run += 1
			if result.aborted_due_to_infra_error:
				hb.record_failure("stage2_round", "Stage 2 infrastructure error")
				frappe.logger("jk_sync").warning(
					"Stage 2 RQ worker pass %s aborted due to worker-wide infrastructure error "
					"(branch=%s, processed=%s, released_unprocessed=%s, lease_released=%s)",
					result.worker_id,
					result.branch_id,
					result.processed_count,
					result.released_unprocessed_count,
					result.worker_lease_released,
				)

			serialized = serialize_stage2_worker_pass_result(result)
			if first_summary is None:
				first_summary = serialized
			for key in totals:
				totals[key] += int(serialized.get(key) or 0)
			agg_events.extend(serialized.get("events") or [])
			stopped_due_to_time_budget = stopped_due_to_time_budget or bool(result.stopped_due_to_time_budget)
			aborted_due_to_infra_error = aborted_due_to_infra_error or bool(result.aborted_due_to_infra_error)
			aborted_due_to_lease_loss = aborted_due_to_lease_loss or bool(result.aborted_due_to_lease_loss)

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
				hb.record_failure(result.branch_id, f"retried={ret_c}, dlq={dlq_c}", count=ret_c + dlq_c)
			if result.claimed_count > 0:
				per_ev_ms = [max(1, round_ms // max(1, int(result.claimed_count)))] * max(1, comp_c)
				record_metric_bucket(
					role="CLOUD",
					branch_id=result.branch_id or "ALL",
					event_type="STAGE2",
					retried=ret_c,
					dead_letter=dlq_c,
					blocked=blk_c,
					failed=ret_c + dlq_c,
					duration_ms_samples=per_ev_ms,
				)

			if (
				result.claimed_count == 0
				or result.aborted_due_to_infra_error
				or result.aborted_due_to_lease_loss
				or result.stopped_due_to_time_budget
				or result.released_unprocessed_count > 0
			):
				break

	self_reenqueued = False
	if (
		self_reenqueue
		and totals["claimed_count"] > 0
		and not aborted_due_to_infra_error
		and _has_ready_stage2_work(branch_ids=branch_ids)
	):
		reenq = enqueue_stage2_worker_pass(
			enqueue_after_commit=False,
			deduplicate=True,
			require_enabled=require_enabled,
			raise_on_error=False,
			batch_size=batch_size,
			lease_ttl_seconds=lease_ttl_seconds,
			max_duration_seconds=max_duration_seconds,
			branch_ids=branch_ids,
		)
		self_reenqueued = bool(reenq)

	out = dict(first_summary or {"skipped": False})
	out.update(totals)
	out["stopped_due_to_time_budget"] = stopped_due_to_time_budget
	out["aborted_due_to_infra_error"] = aborted_due_to_infra_error
	out["aborted_due_to_lease_loss"] = aborted_due_to_lease_loss
	out["events"] = agg_events
	out["rounds_run"] = rounds_run
	out["self_reenqueued"] = self_reenqueued
	return out


def _select_dedup_stage2_job_id() -> str | None:
	"""Pick an available multi-slot queued job ID (`:0`..`:3`) so at most 1 queued follow-up exists per wave."""
	from frappe.utils.background_jobs import get_job_status

	for slot in (0, 1, 2, 3):
		cand = f"jk_sync:stage2:dispatch:{slot}"
		st = get_job_status(cand)
		st_val = str(getattr(st, "value", st) or "").lower()
		if st_val == "queued":
			return None
		if st_val != "started":
			return cand
	return None


def enqueue_stage2_worker_pass(
	*,
	queue: str = STAGE2_DEFAULT_RQ_QUEUE,
	timeout: int = STAGE2_TIMEOUTS.rq_job_timeout,
	enqueue_after_commit: bool = True,
	job_id: str | None = None,
	deduplicate: bool = False,
	require_enabled: bool = True,
	raise_on_error: bool = True,
	**job_kwargs: Any,
) -> Any | None:
	"""Enqueue one bounded ``execute_stage2_worker_job`` via Frappe's RQ infrastructure."""
	if require_enabled and not _is_stage2_cloud_worker_enabled():
		return None

	lease_ttl = int(job_kwargs.get("lease_ttl_seconds", STAGE2_TIMEOUTS.lease_ttl))
	if int(timeout) < 1:
		raise ValueError(f"timeout must be >= 1, got {timeout}")
	if int(timeout) >= lease_ttl:
		raise ValueError(
			f"RQ job timeout ({timeout}s) must be strictly less than Stage 2 lease_ttl ({lease_ttl}s)"
		)

	try:
		resolved_job_id = job_id
		if deduplicate and not resolved_job_id:
			resolved_job_id = _select_dedup_stage2_job_id()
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

		return frappe.enqueue(STAGE2_RQ_JOB_METHOD, **enqueue_kwargs)
	except Exception:
		if raise_on_error:
			raise
		frappe.logger("jk_sync").warning(
			"Stage 2 RQ enqueue failed cleanly (queue=%s); fallback cron sweep will recover",
			queue,
			exc_info=True,
		)
		return None


def scheduled_stage2_fallback() -> dict[str, Any]:
	"""Scheduled Cloud fallback sweep: recovers expired Stage 2 leases, retries, DLQ, and backlog."""
	if not _is_stage2_cloud_worker_enabled():
		return {"skipped": True, "reason": "SYNC_V2_DISABLED_OR_NOT_CLOUD"}

	from jk_sync.sync.dependencies import drain_dependency_recompute_batch, process_dlq_propagation_batch
	from jk_sync.sync.runtime_locks import acquire_runtime_lease, release_runtime_lease
	from jk_sync.sync.stage2 import purge_expired_stage2_worker_leases, recover_expired_stage2_inbox_leases

	owner_id = f"s2sched-{frappe.generate_hash(length=8)}"
	tok = str(uuid.uuid4())
	lease = acquire_runtime_lease("stage2_scheduler_fallback", owner_id, tok, lease_seconds=60)
	if not lease.get("acquired"):
		return {"skipped": True, "reason": "STAGE2_FALLBACK_LOCK_HELD"}

	fv = int(lease["fence_version"])
	from jk_sync.sync.heartbeat import WorkerHeartbeatSession

	try:
		with WorkerHeartbeatSession(
			worker_type="STAGE2_FALLBACK",
			queue_name="scheduled_stage2_fallback",
			role="CLOUD",
			worker_id=owner_id,
			job_id="stage2-fallback",
			persist_db=True,
		) as hb:
			expired_workers = purge_expired_stage2_worker_leases()
			recovered_events = recover_expired_stage2_inbox_leases(limit=100)
			drained = drain_dependency_recompute_batch(limit=50)
			dlq_res = process_dlq_propagation_batch(worker_id=owner_id, batch_limit=50)
			enqueued = enqueue_stage2_worker_pass(
				enqueue_after_commit=False,
				deduplicate=True,
				require_enabled=True,
				raise_on_error=False,
			)
			inline_run = None
			if enqueued is None:
				# Redis/RQ unavailable or job already queued: run one bounded inline recovery pass only if RQ down
				from frappe.utils.background_jobs import get_job_status

				try:
					_ = get_job_status("jk_sync:stage2:dispatch:0")
				except Exception:
					inline_run = execute_stage2_worker_job(require_enabled=True, self_reenqueue=False)

			hb.record_success(
				"stage2-fallback",
				extra={
					"purged_worker_leases": expired_workers,
					"recovered_inbox_leases": len(recovered_events),
					"enqueued_job": bool(enqueued),
				},
			)
			return {
				"skipped": False,
				"purged_worker_leases": expired_workers,
				"recovered_inbox_leases": len(recovered_events),
				"recompute_drained": len(drained.processed_events),
				"dlq_transitioned": len(dlq_res.transitioned_events),
				"enqueued_job": bool(enqueued),
				"inline_fallback": inline_run,
			}
	finally:
		release_runtime_lease("stage2_scheduler_fallback", owner_id, tok, fv)

