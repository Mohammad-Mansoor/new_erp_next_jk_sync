"""Phase 1B tests: strict_sync_transaction, watchdogs, fencing, branch_seq_id, and Stage 2/3 SQL ordering."""

from __future__ import annotations

import threading
import time
import uuid
from datetime import datetime, timedelta

import frappe
import pymysql
from frappe.tests.utils import FrappeTestCase

from jk_sync.db.queries import (
	STAGE2_CANDIDATE_SQL,
	STAGE3_CANDIDATE_SQL,
	allocate_local_outbox_seq_id,
	fetch_stage2_candidates_for_branch,
	fetch_stage3_candidates_for_group,
)
from jk_sync.db.tx import (
	STAGE2_TIMEOUTS,
	STAGE3_TIMEOUTS,
	FencingLostError,
	SyncTimeoutProfile,
	SyncTransactionBrokenError,
	SyncTransactionCommitError,
	execute_fenced_update,
	is_connection_lost_error,
	strict_sync_transaction,
)


class TestPhase1BTxAndOrdering(FrappeTestCase):
	def setUp(self) -> None:
		self._inbox_ids: list[str] = []
		self._recompute_ids: list[str] = []
		self._stage3_groups: list[str] = []

	def tearDown(self) -> None:
		# Ensure connection is open after tests that deliberately trigger idle timeout kills
		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		frappe.db.rollback()

		if self._recompute_ids:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` IN %s",
				(tuple(self._recompute_ids),),
			)
		if self._stage3_groups:
			frappe.db.sql(
				"DELETE FROM `jk_sync_stage3_group` WHERE `group_key` IN %s",
				(tuple(self._stage3_groups),),
			)
		if self._inbox_ids:
			frappe.db.sql(
				"DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s",
				(tuple(self._inbox_ids),),
			)
		frappe.db.commit()

	def _insert_inbox_row(
		self,
		*,
		event_id: str,
		branch_id: str,
		branch_seq_id: int | None,
		status: str,
		stage2_priority: int = 20,
		unmet_stage2_deps: int = 0,
		unmet_stage3_deps: int = 0,
		warehouses_verified: int = 1,
		stage3_group_key: str | None = None,
		posting_datetime: datetime | None = None,
		next_retry_at: datetime | None = None,
		claim_token: str | None = None,
		fence_version: int = 0,
		lease_expires_at: datetime | None = None,
	) -> None:
		self._inbox_ids.append(event_id)
		now = frappe.utils.now_datetime()
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox` (
				`name`, `event_id`, `branch_id`, `branch_seq_id`, `event_type`, `status`,
				`payload_hash`, `stage2_priority`, `unmet_stage2_deps`, `unmet_stage3_deps`,
				`warehouses_verified`, `stage3_group_key`, `posting_datetime`, `next_retry_at`,
				`claim_token`, `fence_version`, `lease_expires_at`, `creation`, `modified`
			)
			VALUES (
				%s, %s, %s, %s, 'POS Invoice', %s,
				%s, %s, %s, %s,
				%s, %s, %s, %s,
				%s, %s, %s, %s, %s
			)
			""",
			(
				event_id,
				event_id,
				branch_id,
				branch_seq_id,
				status,
				f"hash-{event_id}",
				stage2_priority,
				unmet_stage2_deps,
				unmet_stage3_deps,
				warehouses_verified,
				stage3_group_key,
				posting_datetime,
				next_retry_at,
				claim_token,
				fence_version,
				lease_expires_at,
				now,
				now,
			),
		)

	# ------------------------------------------------------------------
	# 1. Timeout hierarchy invariants
	# ------------------------------------------------------------------
	def test_timeout_profile_hierarchy_enforced(self) -> None:
		self.assertLess(
			STAGE2_TIMEOUTS.max_statement_time + STAGE2_TIMEOUTS.idle_tx_timeout,
			STAGE2_TIMEOUTS.rq_job_timeout,
		)
		self.assertLess(STAGE2_TIMEOUTS.rq_job_timeout, STAGE2_TIMEOUTS.lease_ttl)

		self.assertLess(
			STAGE3_TIMEOUTS.max_statement_time + STAGE3_TIMEOUTS.idle_tx_timeout,
			STAGE3_TIMEOUTS.rq_job_timeout,
		)
		self.assertLess(STAGE3_TIMEOUTS.rq_job_timeout, STAGE3_TIMEOUTS.lease_ttl)

		# Additive max_statement_time + idle_tx_timeout colliding with rq_job_timeout must fail
		with self.assertRaises(ValueError):
			SyncTimeoutProfile("BAD", max_statement_time=60, idle_tx_timeout=120, rq_job_timeout=180, lease_ttl=300)

	# ------------------------------------------------------------------
	# 2. Branch-scoped sequence allocation & concurrency
	# ------------------------------------------------------------------
	def test_concurrent_branch_local_sequence_allocation_produces_distinct_ids(self) -> None:
		site = frappe.local.site
		results: list[int] = []
		errors: list[Exception] = []
		lock = threading.Lock()
		barrier = threading.Barrier(6)

		def _worker() -> None:
			try:
				frappe.init(site=site)
				frappe.connect()
				barrier.wait(timeout=5)
				local_ids = [allocate_local_outbox_seq_id() for _ in range(5)]
				with lock:
					results.extend(local_ids)
			except Exception as exc:
				with lock:
					errors.append(exc)
			finally:
				frappe.destroy()

		threads = [threading.Thread(target=_worker) for _ in range(6)]
		for t in threads:
			t.start()
		for t in threads:
			t.join(timeout=15)

		self.assertEqual(errors, [])
		self.assertEqual(len(results), 30)
		self.assertEqual(len(set(results)), 30, msg="Concurrent sequence allocations must never collide")

	# ------------------------------------------------------------------
	# 3. Actual Stage 3 & Stage 2 SQL ordering across multiple branches
	# ------------------------------------------------------------------
	def test_stage3_sql_ordering_multibranch_shared_warehouse(self) -> None:
		lane = f"S3::WH::TEST-SHARED-WH-{uuid.uuid4().hex[:8]}"
		t1 = datetime(2026, 11, 26, 10, 0, 0)
		t2 = datetime(2026, 11, 26, 10, 0, 5)  # Tie timestamp shared across BR01, BR02, BR03
		t3 = datetime(2026, 11, 26, 10, 0, 10)
		now = datetime(2026, 11, 26, 11, 0, 0)

		# Earlier timestamp on BR02 must go first despite higher branch_id and higher seq
		self._insert_inbox_row(
			event_id="EVT-T1-BR02-999",
			branch_id="BR02",
			branch_seq_id=1_900_999,
			status="STAGE2_DONE",
			stage3_group_key=lane,
			posting_datetime=t1,
		)

		# Identical timestamp t2 across BR01, BR02, BR03:
		# BR02 has LOWER branch_seq_id (1000001) than BR01 (1000005),
		# yet BR01's events MUST stay grouped under BR01 (ordered by BR01's own seq: 1000002 then 1000005)
		# before BR02 (1000001 then 1000003), before BR03 (legacy NULL A, legacy NULL B, then 1000001).
		self._insert_inbox_row(
			event_id="EVT-T2-BR01-S5",
			branch_id="BR01",
			branch_seq_id=1_900_005,
			status="STAGE2_DONE",
			stage3_group_key=lane,
			posting_datetime=t2,
		)
		self._insert_inbox_row(
			event_id="EVT-T2-BR01-S2",
			branch_id="BR01",
			branch_seq_id=1_900_002,
			status="STAGE3_RETRY_WAIT",
			stage3_group_key=lane,
			posting_datetime=t2,
			next_retry_at=now - timedelta(seconds=5),
		)
		self._insert_inbox_row(
			event_id="EVT-T2-BR02-S3",
			branch_id="BR02",
			branch_seq_id=1_900_003,
			status="STAGE2_DONE",
			stage3_group_key=lane,
			posting_datetime=t2,
		)
		self._insert_inbox_row(
			event_id="EVT-T2-BR02-S1",
			branch_id="BR02",
			branch_seq_id=1_900_001,
			status="STAGE2_DONE",
			stage3_group_key=lane,
			posting_datetime=t2,
		)
		self._insert_inbox_row(
			event_id="EVT-T2-BR03-LEG-B",
			branch_id="BR03",
			branch_seq_id=None,
			status="STAGE2_DONE",
			stage3_group_key=lane,
			posting_datetime=t2,
		)
		self._insert_inbox_row(
			event_id="EVT-T2-BR03-LEG-A",
			branch_id="BR03",
			branch_seq_id=None,
			status="STAGE2_DONE",
			stage3_group_key=lane,
			posting_datetime=t2,
		)
		self._insert_inbox_row(
			event_id="EVT-T2-BR03-S1",
			branch_id="BR03",
			branch_seq_id=1_900_001,
			status="STAGE2_DONE",
			stage3_group_key=lane,
			posting_datetime=t2,
		)

		# Later timestamp t3 on BR01
		self._insert_inbox_row(
			event_id="EVT-T3-BR01-S1",
			branch_id="BR01",
			branch_seq_id=1_900_001,
			status="STAGE2_DONE",
			stage3_group_key=lane,
			posting_datetime=t3,
		)

		# Non-eligible rows that MUST be excluded:
		# (a) future retry_at, (b) unmet_stage3_deps > 0, (c) warehouses_verified = 0
		self._insert_inbox_row(
			event_id="EVT-EXCL-FUTURE-RETRY",
			branch_id="BR01",
			branch_seq_id=1_900_010,
			status="STAGE3_RETRY_WAIT",
			stage3_group_key=lane,
			posting_datetime=t1,
			next_retry_at=now + timedelta(seconds=60),
		)
		self._insert_inbox_row(
			event_id="EVT-EXCL-UNMET-DEP",
			branch_id="BR01",
			branch_seq_id=1_900_011,
			status="STAGE2_DONE",
			stage3_group_key=lane,
			posting_datetime=t1,
			unmet_stage3_deps=1,
		)
		self._insert_inbox_row(
			event_id="EVT-EXCL-UNVERIFIED-WH",
			branch_id="BR01",
			branch_seq_id=1_900_012,
			status="STAGE2_DONE",
			stage3_group_key=lane,
			posting_datetime=t1,
			warehouses_verified=0,
		)
		frappe.db.commit()

		ordered = fetch_stage3_candidates_for_group(lane, now=now, limit=20)
		self.assertEqual(
			[row["event_id"] for row in ordered],
			[
				"EVT-T1-BR02-999",
				"EVT-T2-BR01-S2",
				"EVT-T2-BR01-S5",
				"EVT-T2-BR02-S1",
				"EVT-T2-BR02-S3",
				"EVT-T2-BR03-LEG-A",
				"EVT-T2-BR03-LEG-B",
				"EVT-T2-BR03-S1",
				"EVT-T3-BR01-S1",
			],
		)

		# Confirm single-row claim returns exact head candidate
		head = fetch_stage3_candidates_for_group(lane, now=now, limit=1)
		self.assertEqual(head[0]["event_id"], "EVT-T1-BR02-999")

		# Verify MariaDB EXPLAIN considers idx_inbox_s3_claim for Stage 3 query
		explain_rows = frappe.db.sql(f"EXPLAIN {STAGE3_CANDIDATE_SQL}", (lane, now, 1), as_dict=True)
		possible_keys = (explain_rows[0].get("possible_keys") or "").split(",")
		self.assertIn("idx_inbox_s3_claim", possible_keys)

	def test_stage2_sql_ordering_isolated_per_branch(self) -> None:
		now = datetime(2026, 11, 26, 11, 0, 0)
		b1 = f"BR-S2-A-{uuid.uuid4().hex[:6]}"
		b2 = f"BR-S2-B-{uuid.uuid4().hex[:6]}"

		# Branch 2 has higher priority / lower seq, MUST NOT bleed into Branch 1's query
		self._insert_inbox_row(
			event_id=f"EVT-{b2}-P10",
			branch_id=b2,
			branch_seq_id=1_000_001,
			status="RECEIVED",
			stage2_priority=10,
		)
		self._insert_inbox_row(
			event_id=f"EVT-{b1}-P20-S2",
			branch_id=b1,
			branch_seq_id=1_000_002,
			status="RECEIVED",
			stage2_priority=20,
		)
		self._insert_inbox_row(
			event_id=f"EVT-{b1}-P10-OPEN",
			branch_id=b1,
			branch_seq_id=1_000_003,
			status="RECEIVED",
			stage2_priority=10,
		)
		self._insert_inbox_row(
			event_id=f"EVT-{b1}-P20-S1",
			branch_id=b1,
			branch_seq_id=1_000_001,
			status="STAGE2_RETRY_WAIT",
			stage2_priority=20,
			next_retry_at=now - timedelta(seconds=1),
		)
		self._insert_inbox_row(
			event_id=f"EVT-{b1}-BLOCKED",
			branch_id=b1,
			branch_seq_id=1_000_000,
			status="RECEIVED",
			stage2_priority=10,
			unmet_stage2_deps=1,
		)
		frappe.db.commit()

		b1_rows = fetch_stage2_candidates_for_branch(b1, now=now, limit=10)
		self.assertEqual(
			[r["event_id"] for r in b1_rows],
			[f"EVT-{b1}-P10-OPEN", f"EVT-{b1}-P20-S1", f"EVT-{b1}-P20-S2"],
		)
		self.assertTrue(all(r["branch_id"] == b1 for r in b1_rows))

		explain_rows = frappe.db.sql(f"EXPLAIN {STAGE2_CANDIDATE_SQL}", (b1, now, 1), as_dict=True)
		possible_keys = (explain_rows[0].get("possible_keys") or "").split(",")
		self.assertIn("idx_inbox_s2_claim", possible_keys)

	# ------------------------------------------------------------------
	# 4. strict_sync_transaction & execute_fenced_update behavior
	# ------------------------------------------------------------------
	def test_strict_sync_transaction_commit_and_session_var_restore(self) -> None:
		probe_id = f"TEST-TX-COMMIT-{uuid.uuid4().hex[:8]}"
		self._recompute_ids.append(probe_id)
		now = frappe.utils.now_datetime()

		orig_stmt = float(frappe.db.sql("SELECT @@SESSION.max_statement_time")[0][0])
		orig_idle = int(frappe.db.sql("SELECT @@SESSION.idle_write_transaction_timeout")[0][0])

		with strict_sync_transaction(max_statement_time=17, idle_tx_timeout=33) as tx:
			self.assertEqual(float(frappe.db.sql("SELECT @@SESSION.max_statement_time")[0][0]), 17.0)
			if tx.idle_watchdogs_active:
				self.assertEqual(int(frappe.db.sql("SELECT @@SESSION.idle_write_transaction_timeout")[0][0]), 33)
			frappe.db.sql(
				"INSERT INTO `jk_sync_dep_recompute` (`event_id`, `created_at`) VALUES (%s, %s)",
				(probe_id, now),
			)
			self.assertFalse(tx.committed)

		self.assertTrue(tx.committed)
		self.assertEqual(float(frappe.db.sql("SELECT @@SESSION.max_statement_time")[0][0]), orig_stmt)
		self.assertEqual(int(frappe.db.sql("SELECT @@SESSION.idle_write_transaction_timeout")[0][0]), orig_idle)
		self.assertTrue(
			frappe.db.sql("SELECT 1 FROM `jk_sync_dep_recompute` WHERE `event_id` = %s", (probe_id,))
		)

	def test_fenced_update_success_and_stale_fence_rolls_back_entire_tx(self) -> None:
		event_id = f"TEST-FENCE-{uuid.uuid4().hex[:10]}"
		probe_id = f"TEST-FENCE-ROLLBACK-{uuid.uuid4().hex[:8]}"
		self._recompute_ids.append(probe_id)
		token_a = str(uuid.uuid4())
		future_lease = frappe.utils.now_datetime() + timedelta(minutes=5)

		self._insert_inbox_row(
			event_id=event_id,
			branch_id="BR01",
			branch_seq_id=None,
			status="STAGE2_PROCESSING",
			claim_token=token_a,
			fence_version=1,
			lease_expires_at=future_lease,
		)
		frappe.db.commit()

		# Stale token must fail fence AND roll back prior DML in the same strict_sync_transaction
		with self.assertRaises(FencingLostError) as cm:
			with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=20):
				frappe.db.sql(
					"INSERT INTO `jk_sync_dep_recompute` (`event_id`, `created_at`) VALUES (%s, NOW(6))",
					(probe_id,),
				)
				execute_fenced_update(
					"""
					UPDATE `tabBranch Sync Inbox`
					SET `status` = 'STAGE2_DONE',
						`claim_token` = NULL,
						`fence_version` = `fence_version` + 1
					WHERE `name` = %s
						AND `status` = 'STAGE2_PROCESSING'
						AND `claim_token` = %s
						AND `fence_version` = %s
						AND `lease_expires_at` > NOW(6)
					""",
					(event_id, "wrong-token", 1),
					expected_rows=1,
					context=f"stage2_finish:{event_id}",
				)

		self.assertEqual(cm.exception.expected_rows, 1)
		self.assertEqual(cm.exception.actual_rows, 0)
		self.assertEqual(
			frappe.db.sql("SELECT 1 FROM `jk_sync_dep_recompute` WHERE `event_id` = %s", (probe_id,)),
			(),
			msg="Stale fence must roll back earlier writes atomically",
		)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", event_id, "status"), "STAGE2_PROCESSING")

		# Valid token + matching fence_version succeeds and bumps fence_version atomically
		with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=20):
			affected = execute_fenced_update(
				"""
				UPDATE `tabBranch Sync Inbox`
				SET `status` = 'STAGE2_DONE',
					`claim_token` = NULL,
					`fence_version` = `fence_version` + 1
				WHERE `name` = %s
					AND `status` = 'STAGE2_PROCESSING'
					AND `claim_token` = %s
					AND `fence_version` = %s
					AND `lease_expires_at` > NOW(6)
				""",
				(event_id, token_a, 1),
				expected_rows=1,
				context=f"stage2_finish:{event_id}",
			)
			self.assertEqual(affected, 1)

		status, fence_v, tok = frappe.db.get_value(
			"Branch Sync Inbox", event_id, ["status", "fence_version", "claim_token"]
		)
		self.assertEqual(status, "STAGE2_DONE")
		self.assertEqual(int(fence_v), 2)
		self.assertIsNone(tok)

	def test_concurrent_two_worker_fencing_race_exactly_one_wins(self) -> None:
		group_key = f"S3::WH::RACE-{uuid.uuid4().hex[:8]}"
		self._stage3_groups.append(group_key)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_stage3_group`
				(`group_key`, `lane_type`, `warehouse`, `status`, `fence_version`, `last_served_at`)
			VALUES (%s, 'WAREHOUSE', 'RACE-WH', 'IDLE', 0, '1970-01-01 00:00:00.000000')
			""",
			(group_key,),
		)
		frappe.db.commit()

		site = frappe.local.site
		barrier = threading.Barrier(2)
		outcomes: list[str] = []
		lock = threading.Lock()

		def _contender(worker_label: str) -> None:
			try:
				frappe.init(site=site)
				frappe.connect()
				token = f"tok-{worker_label}-{uuid.uuid4().hex[:6]}"
				barrier.wait(timeout=5)
				with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=20):
					execute_fenced_update(
						"""
						UPDATE `jk_sync_stage3_group`
						SET `status` = 'BUSY',
							`locked_by` = %s,
							`claim_token` = %s,
							`lease_expires_at` = NOW(6) + INTERVAL 5 MINUTE,
							`fence_version` = `fence_version` + 1
						WHERE `group_key` = %s
							AND `status` = 'IDLE'
							AND `fence_version` = 0
						""",
						(worker_label, token, group_key),
						expected_rows=1,
						context=f"claim:{group_key}",
					)
				with lock:
					outcomes.append("WON")
			except FencingLostError:
				with lock:
					outcomes.append("FENCE_LOST")
			except Exception as exc:
				with lock:
					outcomes.append(f"ERR:{type(exc).__name__}:{exc}")
			finally:
				frappe.destroy()

		t1 = threading.Thread(target=_contender, args=("worker-A",))
		t2 = threading.Thread(target=_contender, args=("worker-B",))
		t1.start()
		t2.start()
		t1.join(timeout=15)
		t2.join(timeout=15)

		self.assertEqual(sorted(outcomes), ["FENCE_LOST", "WON"])
		row = frappe.db.sql(
			"SELECT status, fence_version, locked_by FROM `jk_sync_stage3_group` WHERE group_key = %s",
			(group_key,),
			as_dict=True,
		)[0]
		self.assertEqual(row["status"], "BUSY")
		self.assertEqual(int(row["fence_version"]), 1)
		self.assertIn(row["locked_by"], ("worker-A", "worker-B"))

	def test_premature_inner_commit_and_reconnect_and_nesting_are_blocked(self) -> None:
		probe_id = f"TEST-NO-INNER-COMMIT-{uuid.uuid4().hex[:8]}"
		self._recompute_ids.append(probe_id)

		# 1. Premature frappe.db.commit() is blocked and triggers rollback
		with self.assertRaises(SyncTransactionCommitError):
			with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=20):
				frappe.db.sql(
					"INSERT INTO `jk_sync_dep_recompute` (`event_id`, `created_at`) VALUES (%s, NOW(6))",
					(probe_id,),
				)
				frappe.db.commit()

		self.assertEqual(
			frappe.db.sql("SELECT 1 FROM `jk_sync_dep_recompute` WHERE `event_id` = %s", (probe_id,)),
			(),
		)

		# 2. Mid-transaction frappe.db.connect(), conn.ping(), and nesting are physically blocked
		with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=20):
			with self.assertRaises(SyncTransactionBrokenError):
				frappe.db.connect()
			with self.assertRaises(SyncTransactionBrokenError):
				frappe.db._conn.ping(reconnect=True)
			with self.assertRaises(SyncTransactionBrokenError):
				with strict_sync_transaction(max_statement_time=5, idle_tx_timeout=10):
					pass

	def test_max_statement_time_triggers_explicit_rollback_and_keeps_connection_healthy(self) -> None:
		probe_id = f"TEST-STMT-TIMEOUT-{uuid.uuid4().hex[:8]}"
		self._recompute_ids.append(probe_id)
		before_conn_id = int(frappe.db.sql("SELECT CONNECTION_ID()")[0][0])

		with self.assertRaises(pymysql.OperationalError) as cm:
			with strict_sync_transaction(max_statement_time=1, idle_tx_timeout=20):
				frappe.db.sql(
					"INSERT INTO `jk_sync_dep_recompute` (`event_id`, `created_at`) VALUES (%s, NOW(6))",
					(probe_id,),
				)
				# MariaDB interrupts SLEEP(3) with 1969 WITHOUT rolling back the outer transaction;
				# strict_sync_transaction MUST explicitly roll back the uncommitted INSERT above.
				frappe.db.sql("SELECT SLEEP(3)")

		self.assertTrue(frappe.db.is_statement_timeout(cm.exception))
		self.assertEqual(int(frappe.db.sql("SELECT CONNECTION_ID()")[0][0]), before_conn_id)
		self.assertEqual(
			frappe.db.sql("SELECT 1 FROM `jk_sync_dep_recompute` WHERE `event_id` = %s", (probe_id,)),
			(),
			msg="max_statement_time (1969) must trigger explicit rollback of earlier uncommitted writes",
		)

	def test_idle_write_transaction_timeout_kills_session_and_cleans_up_dead_handle(self) -> None:
		probe_id = f"TEST-IDLE-KILL-{uuid.uuid4().hex[:8]}"
		self._recompute_ids.append(probe_id)

		idle_active = False
		caught: BaseException | None = None
		try:
			with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=2) as tx:
				idle_active = tx.idle_watchdogs_active
				if not idle_active:
					self.skipTest("MariaDB session user cannot set idle_write_transaction_timeout")
				frappe.db.sql(
					"INSERT INTO `jk_sync_dep_recompute` (`event_id`, `created_at`) VALUES (%s, NOW(6))",
					(probe_id,),
				)
				time.sleep(2.8)
				# Follow-up statement on the MariaDB-killed session must raise connection lost
				# and MUST NOT silently reconnect.
				frappe.db.sql("SELECT 1")
		except BaseException as exc:
			caught = exc

		self.assertIsNotNone(caught)
		self.assertTrue(
			is_connection_lost_error(caught) or isinstance(caught, SyncTransactionBrokenError),
			msg=f"Unexpected exception after idle timeout kill: {type(caught).__name__}: {caught}",
		)
		# Dead socket must have been closed cleanly so next DB operation reconnects fresh
		self.assertIsNone(frappe.db._conn)
		frappe.db.connect()
		self.assertEqual(
			frappe.db.sql("SELECT 1 FROM `jk_sync_dep_recompute` WHERE `event_id` = %s", (probe_id,)),
			(),
			msg="MariaDB server kill via idle_write_transaction_timeout must have rolled back uncommitted write",
		)
