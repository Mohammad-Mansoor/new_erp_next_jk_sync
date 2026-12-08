"""Strict fenced transaction primitives and MariaDB session watchdogs for Sync v2 (Phase 1B).

Design guarantees:
1. Single live MariaDB connection throughout the transaction: all Frappe and PyMySQL
   mid-transaction reconnect paths (``frappe.db.connect``, ``conn.connect``, ``conn.ping``,
   ``conn.auto_reconnect``) are blocked while active so a killed/aborted session can never
   silently reconnect and commit a split-brain half-transaction.
2. Premature inner ``frappe.db.commit()`` is blocked by default so ERPNext hooks or helpers
   cannot commit business documents before pre-commit fencing updates succeed.
3. MariaDB session watchdogs (``max_statement_time`` + ``idle_*_transaction_timeout``) follow
   the strictly nested timeout hierarchy: ``max_statement_time + idle_tx_timeout < rq_job_timeout < lease_ttl``.
4. Explicit ``frappe.db.rollback()`` is guaranteed on ``max_statement_time`` (error 1969, where
   MariaDB keeps the connection open without rolling back the outer transaction), and dead
   sockets (errors 2006/2013 after ``idle_write_transaction_timeout``) are closed cleanly in
   ``finally`` so subsequent worker tasks reconnect cleanly.
5. ``execute_fenced_update()`` inspects ``frappe.db._cursor.rowcount`` directly instead of
   ``frappe.db.sql()``'s return value (which is ``()`` for ``UPDATE``/``DELETE`` in Frappe).
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Iterator

import frappe
import pymysql

CONNECTION_LOST_ERRNOS = frozenset({2006, 2013, 2055, 4031})
IDLE_TIMEOUT_VARS = (
	"idle_transaction_timeout",
	"idle_write_transaction_timeout",
	"idle_readonly_transaction_timeout",
)


class SyncTransactionError(Exception):
	"""Base error for strict Sync v2 transaction and fencing violations."""


class FencingLostError(SyncTransactionError):
	"""Raised when a fenced UPDATE/DELETE affects an unexpected number of rows."""

	def __init__(self, expected_rows: int, actual_rows: int, context: str = "") -> None:
		self.expected_rows = expected_rows
		self.actual_rows = actual_rows
		self.context = context
		suffix = f" ({context})" if context else ""
		super().__init__(
			f"Fencing check failed{suffix}: expected {expected_rows} row(s), affected {actual_rows}"
		)


class SyncTransactionBrokenError(SyncTransactionError):
	"""Raised when connection integrity is violated inside strict_sync_transaction."""


class SyncTransactionCommitError(SyncTransactionError):
	"""Raised when unauthorized frappe.db.commit() is called inside strict_sync_transaction."""


@dataclass(frozen=True)
class SyncTimeoutProfile:
	"""Strictly nested timeout budget for a Sync v2 worker stage (all values in seconds)."""

	name: str
	max_statement_time: int
	idle_tx_timeout: int
	rq_job_timeout: int
	lease_ttl: int

	def __post_init__(self) -> None:
		if self.max_statement_time <= 0 or self.idle_tx_timeout <= 0:
			raise ValueError(f"{self.name}: DB timeouts must be positive integers")
		worst_case_db_hold = self.max_statement_time + self.idle_tx_timeout
		if not (worst_case_db_hold < self.rq_job_timeout < self.lease_ttl):
			raise ValueError(
				f"{self.name}: invalid timeout hierarchy — require "
				f"max_statement_time ({self.max_statement_time}) + idle_tx_timeout ({self.idle_tx_timeout}) "
				f"= {worst_case_db_hold} < rq_job_timeout ({self.rq_job_timeout}) < lease_ttl ({self.lease_ttl})"
			)


STAGE2_TIMEOUTS = SyncTimeoutProfile(
	name="STAGE2",
	max_statement_time=60,
	idle_tx_timeout=90,
	rq_job_timeout=180,
	lease_ttl=300,
)

STAGE3_TIMEOUTS = SyncTimeoutProfile(
	name="STAGE3",
	max_statement_time=90,
	idle_tx_timeout=120,
	rq_job_timeout=240,
	lease_ttl=360,
)


@dataclass
class StrictSyncTxContext:
	"""Live metadata exposed inside a ``strict_sync_transaction`` block."""

	connection_id: int
	max_statement_time: float
	idle_tx_timeout: int
	idle_watchdogs_active: bool = False
	committed: bool = False


def is_connection_lost_error(exc: BaseException) -> bool:
	"""Return True if ``exc`` indicates a dropped or server-terminated MariaDB connection."""
	if isinstance(exc, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, pymysql.InterfaceError)):
		return True
	if isinstance(exc, pymysql.OperationalError):
		errno = exc.args[0] if exc.args else None
		if errno in CONNECTION_LOST_ERRNOS:
			return True
	cause = exc.__cause__ or exc.__context__
	if cause is not None and cause is not exc:
		return is_connection_lost_error(cause)
	return False


def _is_conn_open(conn: Any) -> bool:
	return bool(conn is not None and getattr(conn, "open", False) and getattr(conn, "_sock", None) is not None)


def _read_session_var(var_name: str) -> Any | None:
	try:
		rows = frappe.db.sql(f"SELECT @@SESSION.`{var_name}`")
		return rows[0][0] if rows else None
	except Exception:
		return None


def _set_session_var(var_name: str, value: Any) -> bool:
	try:
		frappe.db.sql(f"SET SESSION `{var_name}` = %s", (value,))
		return True
	except Exception:
		return False


def _reset_frappe_tx_callbacks() -> None:
	for attr in ("before_commit", "after_commit", "before_rollback", "after_rollback"):
		cb = getattr(frappe.db, attr, None)
		if cb is not None and hasattr(cb, "reset"):
			cb.reset()
	if hasattr(frappe.db, "value_cache") and hasattr(frappe.db.value_cache, "clear"):
		frappe.db.value_cache.clear()


def _close_dead_connection() -> None:
	try:
		frappe.db.close()
	except Exception:
		frappe.db._cursor = None
		frappe.db._conn = None


def execute_fenced_update(
	query: str,
	values: tuple[Any, ...] | dict[str, Any] | list[Any] | None = None,
	*,
	expected_rows: int = 1,
	context: str = "",
) -> int:
	"""Execute a parameterized fenced UPDATE/DELETE and verify exact cursor rowcount.

	Frappe's ``frappe.db.sql()`` returns ``()`` for DML statements; this helper checks
	``frappe.db._cursor.rowcount`` directly and raises ``FencingLostError`` on mismatch.
	"""
	if values is None:
		frappe.db.sql(query)
	else:
		frappe.db.sql(query, values)

	cursor = getattr(frappe.db, "_cursor", None)
	actual_rows = int(cursor.rowcount) if cursor is not None and cursor.rowcount is not None else -1
	if actual_rows != expected_rows:
		raise FencingLostError(expected_rows=expected_rows, actual_rows=actual_rows, context=context)
	return actual_rows


@contextmanager
def strict_sync_transaction(
	*,
	timeout_profile: SyncTimeoutProfile | None = None,
	max_statement_time: float | None = None,
	idle_tx_timeout: int | None = None,
	forbid_inner_commit: bool = True,
) -> Iterator[StrictSyncTxContext]:
	"""Run a fenced Sync v2 transaction on one non-reconnecting MariaDB connection with watchdogs.

	- Normal exit: verifies connection identity has not changed and executes a single real commit.
	- Exception exit: rolls back cleanly on live connections (including error 1969 statement timeout),
	  or closes the dead socket cleanly if MariaDB terminated the session (e.g., idle timeout).
	- Always restores original session timeouts, reconnect hooks, and commit hooks in ``finally``.
	"""
	if getattr(frappe.local, "_in_strict_sync_tx", False):
		raise SyncTransactionBrokenError("Nested strict_sync_transaction is not permitted")

	stmt_timeout = (
		float(max_statement_time)
		if max_statement_time is not None
		else float(timeout_profile.max_statement_time if timeout_profile else STAGE2_TIMEOUTS.max_statement_time)
	)
	idle_timeout = (
		int(idle_tx_timeout)
		if idle_tx_timeout is not None
		else int(timeout_profile.idle_tx_timeout if timeout_profile else STAGE2_TIMEOUTS.idle_tx_timeout)
	)
	if stmt_timeout <= 0 or idle_timeout <= 0:
		raise ValueError("max_statement_time and idle_tx_timeout must be > 0")

	if not _is_conn_open(getattr(frappe.db, "_conn", None)):
		frappe.db.connect()

	conn = frappe.db._conn
	if not _is_conn_open(conn):
		raise SyncTransactionBrokenError("Database connection is not open before transaction start")

	conn_id = int(frappe.db.sql("SELECT CONNECTION_ID()")[0][0])

	# Snapshot existing session watchdog settings before mutating them
	prev_max_stmt = _read_session_var("max_statement_time")
	prev_idle_vars = {var: _read_session_var(var) for var in IDLE_TIMEOUT_VARS}

	if not _set_session_var("max_statement_time", stmt_timeout):
		raise SyncTransactionBrokenError(f"Failed to set SESSION max_statement_time={stmt_timeout}")

	idle_ok = True
	for var in IDLE_TIMEOUT_VARS:
		if not _set_session_var(var, idle_timeout):
			idle_ok = False
	if not idle_ok:
		frappe.logger("jk_sync").warning(
			"Could not set one or more MariaDB idle_*_transaction_timeout session variables; "
			"falling back to logical-lease recovery and max_statement_time=%s",
			stmt_timeout,
		)

	tx_ctx = StrictSyncTxContext(
		connection_id=conn_id,
		max_statement_time=stmt_timeout,
		idle_tx_timeout=idle_timeout,
		idle_watchdogs_active=idle_ok,
	)

	# Save and patch all reconnect + premature-commit paths
	orig_db_connect = frappe.db.connect
	orig_db_commit = frappe.db.commit
	orig_conn_connect = conn.connect
	orig_conn_ping = conn.ping
	orig_auto_reconnect = getattr(conn, "auto_reconnect", True)

	def _forbid_db_connect(*_args: Any, **_kwargs: Any) -> None:
		raise SyncTransactionBrokenError("Mid-transaction frappe.db.connect() is forbidden")

	def _forbid_conn_connect(*_args: Any, **_kwargs: Any) -> None:
		raise SyncTransactionBrokenError("Mid-transaction PyMySQL reconnect is forbidden")

	def _forbid_conn_ping(*_args: Any, **_kwargs: Any) -> None:
		raise SyncTransactionBrokenError("Mid-transaction PyMySQL ping/reconnect is forbidden")

	def _forbid_inner_commit(*_args: Any, **_kwargs: Any) -> None:
		raise SyncTransactionCommitError("Premature frappe.db.commit() is forbidden inside strict_sync_transaction")

	frappe.local._in_strict_sync_tx = True
	frappe.db.connect = _forbid_db_connect
	conn.connect = _forbid_conn_connect
	conn.ping = _forbid_conn_ping
	conn.auto_reconnect = False
	if forbid_inner_commit:
		frappe.db.commit = _forbid_inner_commit

	conn_dead = False
	try:
		yield tx_ctx

		# Pre-commit connection identity verification (guarantees zero silent reconnect)
		if frappe.db._conn is not conn or not _is_conn_open(conn):
			conn_dead = True
			raise SyncTransactionBrokenError("Database connection lost or swapped before commit")

		current_conn_id = int(frappe.db.sql("SELECT CONNECTION_ID()")[0][0])
		if current_conn_id != conn_id:
			conn_dead = True
			raise SyncTransactionBrokenError(
				f"MariaDB CONNECTION_ID changed mid-transaction ({conn_id} -> {current_conn_id})"
			)

		# Restore max_statement_time before final COMMIT so COMMIT itself is never clipped
		if prev_max_stmt is not None:
			_set_session_var("max_statement_time", prev_max_stmt)

		orig_db_commit()
		tx_ctx.committed = True

	except BaseException as exc:
		if is_connection_lost_error(exc) or not _is_conn_open(conn) or frappe.db._conn is not conn:
			conn_dead = True
			_reset_frappe_tx_callbacks()
		else:
			# Restore max_statement_time BEFORE rollback so rollback cannot be interrupted by a tight timeout
			if prev_max_stmt is not None:
				_set_session_var("max_statement_time", prev_max_stmt)
			try:
				frappe.db.rollback()
			except Exception as rb_exc:
				if is_connection_lost_error(rb_exc) or not _is_conn_open(conn):
					conn_dead = True
					_reset_frappe_tx_callbacks()
				else:
					raise
		raise

	finally:
		# Always restore hooks and thread-local guard first
		frappe.local._in_strict_sync_tx = False
		frappe.db.connect = orig_db_connect
		frappe.db.commit = orig_db_commit
		conn.connect = orig_conn_connect
		conn.ping = orig_conn_ping
		conn.auto_reconnect = orig_auto_reconnect

		if conn_dead or not _is_conn_open(conn) or frappe.db._conn is not conn:
			_close_dead_connection()
		else:
			if prev_max_stmt is not None:
				_set_session_var("max_statement_time", prev_max_stmt)
			for var, prev_val in prev_idle_vars.items():
				if prev_val is not None:
					_set_session_var(var, prev_val)
