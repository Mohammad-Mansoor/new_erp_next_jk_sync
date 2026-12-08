"""Phase 2.2 (Step 5) tests: Stage 2 Failure Classification, Retry/DLQ Handling,
Fenced Lease Renewal, and Bounded Worker Pass on real MariaDB (`development.localhost`).

All 22 tests run against real MariaDB on `development.localhost` exclusively without modifying
`Branch Sync Config` (`is_cloud=0`, `sync_v2_enabled=0`) or any of the 32 legacy Inbox rows.
All disposable ERPNext and Sync v2 records are cleaned up in `tearDown()`.
"""

from __future__ import annotations

import json
import os
import random
import threading
import uuid
from datetime import datetime, timedelta
from unittest.mock import patch

import frappe
import pymysql
from frappe.tests.utils import FrappeTestCase

from jk_sync.db.schema import EPOCH_TIMESTAMP
from jk_sync.db.tx import (
	FencingLostError,
	SyncTransactionBrokenError,
	SyncTransactionCommitError,
)
from jk_sync.sync.dependencies import (
	make_anchor_doc_key,
	mark_anchor_dead_letter_in_tx as real_mark_anchor_dead_letter_in_tx,
)
from jk_sync.sync.stage2 import (
	claim_next_stage2_batch,
	make_stage2_worker_id,
	recover_expired_stage2_inbox_leases,
	release_stage2_worker_lease,
)
from jk_sync.sync.stage2_processor import (
	Stage2DocumentConflictError,
	Stage2PermanentError,
	Stage2RetryableDependencyError,
	Stage2RetryableError,
	_execute_doctype_handler_in_tx as real_execute_doctype_handler_in_tx,
	process_claimed_stage2_event as real_process_claimed_stage2_event,
)
from jk_sync.sync.stage2_worker import (
	DISPOSITION_FENCING_LOST,
	DISPOSITION_PERMANENT,
	DISPOSITION_RETRYABLE,
	Stage2RetryPolicy,
	classify_stage2_failure,
	compute_stage2_retry_delay_seconds,
	format_stage2_error_diagnostic,
	handle_claimed_stage2_event_failure,
	renew_stage2_batch_lease,
	run_stage2_worker_pass,
)
from jk_sync.sync.validators import MultiWarehouseNotAllowedError, WarehouseValidationError

COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
POS_PROFILE_A = "Kabul Cash Register"
WAREHOUSE_A = "Kabul Center - JK"
WAREHOUSE_B = "Karteh Naw - JK"


class TestPhase22Stage2Worker(FrappeTestCase):
	"""Real-MariaDB verification of Phase 2.2 Step 5 on development.localhost."""

	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.db.rollback()

		self._run_tag = uuid.uuid4().hex[:8].upper()
		self._branches: list[str] = []
		self._event_ids: list[str] = []
		self._worker_ids: list[str] = []
		self._users: list[str] = []
		self._items: list[str] = []
		self._pos_openings: list[str] = []
		self._pos_invoices: list[str] = []
		self._pos_closings: list[str] = []

		self.branch_1 = self._register_branch("B1")
		self.cashier_1 = self._create_cashier("c1", self.branch_1)
		self.item_a = self._create_item(f"_Test_S2S5_ItemA_{self._run_tag}")
		self.item_b = self._create_item(f"_Test_S2S5_ItemB_{self._run_tag}")
		frappe.db.commit()

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		else:
			frappe.db.rollback()

		if self._pos_closings:
			clos = tuple(self._pos_closings)
			frappe.db.sql("DELETE FROM `tabPOS Invoice Reference` WHERE `parent` IN %s", (clos,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry Detail` WHERE `parent` IN %s", (clos,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry Taxes` WHERE `parent` IN %s", (clos,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry` WHERE `name` IN %s", (clos,))

		if self._pos_invoices:
			invs = tuple(self._pos_invoices)
			frappe.db.sql("DELETE FROM `tabPOS Invoice Item` WHERE `parent` IN %s", (invs,))
			frappe.db.sql("DELETE FROM `tabPacked Item` WHERE `parenttype` = 'POS Invoice' AND `parent` IN %s", (invs,))
			frappe.db.sql("DELETE FROM `tabSales Invoice Payment` WHERE `parent` IN %s", (invs,))
			frappe.db.sql("DELETE FROM `tabSales Taxes and Charges` WHERE `parent` IN %s", (invs,))
			frappe.db.sql("DELETE FROM `tabPOS Invoice` WHERE `name` IN %s", (invs,))

		if self._pos_openings:
			opes = tuple(self._pos_openings)
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry Detail` WHERE `parent` IN %s", (opes,))
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry` WHERE `name` IN %s", (opes,))

		if self._items:
			its = tuple(self._items)
			frappe.db.sql("DELETE FROM `tabBin` WHERE `item_code` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabUOM Conversion Detail` WHERE `parent` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabItem Default` WHERE `parent` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabItem Price` WHERE `item_code` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabItem` WHERE `name` IN %s", (its,))

		frappe.db.sql("DELETE FROM `jk_sync_dlq_propagation` WHERE `root_docname` LIKE %s", (f"%{self._run_tag}%",))
		if self._event_ids:
			eids = tuple(self._event_ids)
			frappe.db.sql("DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` IN %s", (eids,))
			frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `event_id` IN %s", (eids,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s", (eids,))
		if self._branches:
			brs = tuple(self._branches)
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `jk_sync_branch_fairness` WHERE `branch_id` IN %s", (brs,))
		if self._worker_ids:
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` IN %s", (tuple(self._worker_ids),))
		frappe.db.sql("DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` LIKE %s", (f"%{self._run_tag}%",))

		for email in self._users:
			if frappe.db.exists("User", email):
				frappe.delete_doc("User", email, force=True, ignore_permissions=True)
		for br in self._branches:
			if frappe.db.exists("Cloud Branch Master", br):
				frappe.delete_doc("Cloud Branch Master", br, force=True, ignore_permissions=True)
			frappe.db.sql("DELETE FROM `__Auth` WHERE `doctype` = 'Cloud Branch Master' AND `name` = %s", (br,))

		frappe.db.commit()

		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0)
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0)

	# ------------------------------------------------------------------
	# Disposable fixture builders
	# ------------------------------------------------------------------
	def _register_branch(self, label: str) -> str:
		br = f"P22S5_{self._run_tag}_{label}"
		self._branches.append(br)
		if not frappe.db.exists("Cloud Branch Master", br):
			frappe.get_doc(
				{
					"doctype": "Cloud Branch Master",
					"branch_id": br,
					"api_key": f"key_{br}",
					"api_secret": f"sec_{br}",
				}
			).insert(ignore_permissions=True)
		now = frappe.utils.now_datetime()
		frappe.db.sql(
			"INSERT INTO `jk_sync_branch_fairness` (`branch_id`, `last_dispatched_at`, `updated_at`) VALUES (%s, %s, %s)",
			(br, EPOCH_TIMESTAMP, now),
		)
		return br

	def _create_cashier(self, label: str, branch_id: str) -> str:
		email = f"p22s5_{label}_{self._run_tag.lower()}@example.com"
		self._users.append(email)
		if not frappe.db.exists("User", email):
			frappe.get_doc(
				{
					"doctype": "User",
					"email": email,
					"first_name": "P22S5",
					"last_name": label,
					"enabled": 1,
					"send_welcome_email": 0,
					"branch_id": branch_id,
					"roles": [{"role": "Sales User"}, {"role": "Accounts User"}],
				}
			).insert(ignore_permissions=True)
		return email

	def _create_item(self, item_code: str) -> str:
		self._items.append(item_code)
		if not frappe.db.exists("Item", item_code):
			frappe.get_doc(
				{
					"doctype": "Item",
					"item_code": item_code,
					"item_name": item_code,
					"item_group": "All Item Groups",
					"stock_uom": "Nos",
					"is_stock_item": 1,
					"is_sales_item": 1,
					"standard_rate": 100.0,
				}
			).insert(ignore_permissions=True)
		return item_code

	def _new_worker(self, label: str) -> str:
		wid = make_stage2_worker_id(f"P22S5-{self._run_tag}-{label}")
		self._worker_ids.append(wid)
		return wid

	def _opening_doc_dict(self, *, suffix: str) -> dict:
		name = f"{self.branch_1}-OPE-{self._run_tag}-{suffix}"
		self._pos_openings.append(name)
		return {
			"doctype": "POS Opening Entry",
			"name": name,
			"company": COMPANY,
			"pos_profile": POS_PROFILE_A,
			"user": self.cashier_1,
			"period_start_date": "2026-10-22 08:00:00",
			"posting_date": "2026-10-22",
			"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 100.0}],
		}

	def _invoice_doc_dict(
		self,
		*,
		opening_name: str,
		suffix: str,
		items: list[dict] | None = None,
	) -> dict:
		name = f"{self.branch_1}-PSINV-{self._run_tag}-{suffix}"
		self._pos_invoices.append(name)
		use_items = items or [{"item_code": self.item_a, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A}]
		total = sum(float(r.get("qty", 1)) * float(r.get("rate", 100.0)) for r in use_items)
		return {
			"doctype": "POS Invoice",
			"name": name,
			"company": COMPANY,
			"customer": CUSTOMER,
			"pos_profile": POS_PROFILE_A,
			"custom_pos_opening_entry": opening_name,
			"posting_date": "2026-10-22",
			"posting_time": "11:22:33",
			"set_posting_time": 1,
			"is_pos": 1,
			"update_stock": 1,
			"currency": "AFN",
			"items": use_items,
			"payments": [{"mode_of_payment": "Cash", "amount": total}],
		}

	def _enqueue_inbox(
		self,
		*,
		branch_seq_id: int,
		event_type: str,
		source_doctype: str,
		source_docname: str,
		doc_dict: dict,
		status: str = "RECEIVED",
		stage2_priority: int = 20,
		retry_count: int = 0,
		next_retry_at: datetime | None = None,
		failed_stage: str | None = None,
		unmet_stage2_deps: int = 0,
		event_id: str | None = None,
	) -> str:
		eid = event_id or f"P22S5-{self._run_tag}-{uuid.uuid4().hex[:10]}"
		self._event_ids.append(eid)
		now = frappe.utils.now_datetime()
		payload_str = json.dumps({"event_id": eid, "event_type": event_type, "owner": self.cashier_1, "doc": doc_dict})
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox` (
				`name`, `creation`, `modified`, `modified_by`, `owner`, `docstatus`, `idx`,
				`event_id`, `branch_id`, `branch_seq_id`, `event_type`, `status`,
				`payload_hash`, `source_doctype`, `source_docname`, `owner_user`,
				`stage2_priority`, `unmet_stage2_deps`, `unmet_stage3_deps`,
				`fence_version`, `retry_count`, `next_retry_at`, `failed_stage`,
				`warehouses_verified`, `migrated_v2`, `awaiting_legacy_payload`, `legacy_hash_missing`,
				`payload`
			)
			VALUES (
				%s, %s, %s, 'Administrator', 'Administrator', 0, 0,
				%s, %s, %s, %s, %s,
				%s, %s, %s, %s,
				%s, %s, 0,
				0, %s, %s, %s,
				0, 1, 0, 0,
				%s
			)
			""",
			(
				eid, now, now,
				eid, self.branch_1, branch_seq_id, event_type, status,
				f"hash-{eid}", source_doctype, source_docname, self.cashier_1,
				stage2_priority, unmet_stage2_deps,
				retry_count, next_retry_at, failed_stage,
				payload_str,
			),
		)
		return eid

	def _add_dependency(
		self,
		*,
		event_id: str,
		depends_on_doctype: str,
		depends_on_name: str,
		required_stage: str = "STAGE2",
		applies_to_stage: str = "STAGE2",
	) -> None:
		now = frappe.utils.now_datetime()
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `created_at`
			)
			VALUES (%s, %s, %s, %s, %s, %s, 0, %s)
			""",
			(event_id, self.branch_1, depends_on_doctype, depends_on_name, required_stage, applies_to_stage, now),
		)

	# ------------------------------------------------------------------
	# Test 1: Centralized exception classification matrix & redaction
	# ------------------------------------------------------------------
	def test_01_centralized_failure_classification_matrix(self) -> None:
		# Special: FencingLostError
		c_fence = classify_stage2_failure(FencingLostError(1, 0, context="lost"))
		self.assertEqual(c_fence.disposition, DISPOSITION_FENCING_LOST)
		self.assertFalse(c_fence.abort_worker_pass)

		# Retryable DB contention / timeouts (not worker-wide abort)
		for exc, expected_cat in (
			(frappe.QueryDeadlockError(pymysql.OperationalError(1213, "Deadlock found")), "DB_DEADLOCK"),
			(pymysql.OperationalError(1020, "Record changed since last read"), "DB_DEADLOCK"),
			(frappe.QueryTimeoutError(pymysql.OperationalError(1205, "Lock wait timeout")), "DB_LOCK_TIMEOUT"),
			(pymysql.OperationalError(1969, "Query execution was interrupted (max_statement_time exceeded)"), "DB_STATEMENT_TIMEOUT"),
			(pymysql.OperationalError(4031, "Disconnected by server idle tx timeout"), "DB_IDLE_TX_TIMEOUT"),
			(TimeoutError("socket timed out"), "TIMEOUT"),
		):
			cls = classify_stage2_failure(exc)
			self.assertEqual(cls.disposition, DISPOSITION_RETRYABLE, f"Failed for {exc!r}")
			self.assertEqual(cls.category, expected_cat)
			self.assertFalse(cls.abort_worker_pass)

		# Retryable worker-wide infrastructure failures (abort_worker_pass=True)
		for exc in (
			frappe.InReadOnlyMode("read only"),
			pymysql.OperationalError(1290, "server running with --read-only"),
			pymysql.OperationalError(1792, "Cannot execute statement in a READ ONLY transaction"),
			frappe.SessionStopped("maintenance"),
			pymysql.OperationalError(2006, "MySQL server has gone away"),
			pymysql.OperationalError(2013, "Lost connection during query"),
			pymysql.OperationalError(1040, "Too many connections"),
			SyncTransactionBrokenError("connection dropped"),
			ConnectionResetError("reset by peer"),
		):
			cls = classify_stage2_failure(exc)
			self.assertEqual(cls.disposition, DISPOSITION_RETRYABLE, f"Failed for {exc!r}")
			self.assertTrue(cls.abort_worker_pass, f"Expected abort_worker_pass=True for {exc!r}")

		# Retryable prerequisites & transient operational ValidationError subclasses
		for exc in (
			Stage2RetryableDependencyError("missing opening"),
			Stage2RetryableError("TEMP", "temporary"),
			frappe.LinkValidationError("Could not find Customer: C-1"),
			frappe.DoesNotExistError("POS Invoice INV-1 not found"),
			frappe.TimestampMismatchError("modified concurrently"),
			frappe.DocumentLockedError("doc locked"),
			frappe.QueueOverloaded("busy"),
			frappe.RateLimitExceededError("429"),
			frappe.DuplicateEntryError("POS Invoice", "INV-1", pymysql.IntegrityError(1062, "Duplicate entry 'INV-1' for key 'PRIMARY'")),
		):
			cls = classify_stage2_failure(exc)
			self.assertEqual(cls.disposition, DISPOSITION_RETRYABLE, f"Failed for {exc!r}")
			self.assertFalse(cls.is_unexpected)

		# Permanent failures (payload, conflict, warehouse, cancelled link, validation, permission)
		for exc in (
			Stage2PermanentError("INVALID_PAYLOAD", "bad json"),
			Stage2DocumentConflictError("BRANCH_OWNERSHIP_CONFLICT", "wrong branch"),
			MultiWarehouseNotAllowedError("multiple warehouses"),
			WarehouseValidationError("blank packed warehouse"),
			frappe.CancelledLinkError("linked doc is cancelled"),
			frappe.MandatoryError("missing customer"),
			frappe.ValidationError("accounting period closed"),
			frappe.PermissionError("forbidden"),
			pymysql.IntegrityError(1062, "Duplicate entry 'K1' for key 'idempotency_key'"),
			pymysql.DataError(1406, "Data too long"),
		):
			cls = classify_stage2_failure(exc)
			self.assertEqual(cls.disposition, DISPOSITION_PERMANENT, f"Failed for {exc!r}")
			self.assertFalse(cls.is_unexpected)

		# Conservative unexpected exceptions -> RETRYABLE with is_unexpected=True + secret redaction
		for exc in (
			RuntimeError("unexpected api_secret=TOPSECRET999 Authorization: Bearer abcdef123456 Authorization: token mykey:mysecret99"),
			KeyError("missing_internal_key"),
			SyncTransactionCommitError("inner commit"),
		):
			cls = classify_stage2_failure(exc)
			self.assertEqual(cls.disposition, DISPOSITION_RETRYABLE)
			self.assertTrue(cls.is_unexpected)
			self.assertNotIn("TOPSECRET999", cls.summary)
			self.assertNotIn("abcdef123456", cls.summary)
			self.assertNotIn("mysecret99", cls.summary)

	# ------------------------------------------------------------------
	# Test 2: Retryable failure -> STAGE2_RETRY_WAIT & single retry increment
	# ------------------------------------------------------------------
	def test_02_retryable_failure_transitions_to_stage2_retry_wait_and_increments_once(self) -> None:
		open_dict = self._opening_doc_dict(suffix="T02")
		eid = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=open_dict["name"], doc_dict=open_dict, stage2_priority=10,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 14, 0, 0)
		policy = Stage2RetryPolicy(max_retries=5, base_delay_seconds=10.0, min_delay_seconds=10.0, max_delay_seconds=60.0, jitter_ratio=0.0)
		worker = self._new_worker("T02")

		with patch(
			"jk_sync.sync.stage2_worker.process_claimed_stage2_event",
			side_effect=frappe.QueryDeadlockError(pymysql.OperationalError(1213, "Deadlock")),
		):
			res = run_stage2_worker_pass(
				worker_id=worker,
				batch_size=5,
				retry_policy=policy,
				branch_ids=[self.branch_1],
				now=t0,
			)

		self.assertEqual(res.claimed_count, 1)
		self.assertEqual(res.retried_count, 1)
		self.assertEqual(res.dead_lettered_count, 0)
		self.assertTrue(res.worker_lease_released)

		row = frappe.db.get_value(
			"Branch Sync Inbox",
			eid,
			["status", "retry_count", "next_retry_at", "failed_stage", "locked_by", "claim_token", "locked_at", "lease_expires_at", "fence_version", "error_log"],
			as_dict=True,
		)
		self.assertEqual(row["status"], "STAGE2_RETRY_WAIT")
		self.assertEqual(int(row["retry_count"]), 1)
		self.assertEqual(row["next_retry_at"], t0 + timedelta(seconds=10))
		self.assertEqual(row["failed_stage"], "STAGE2")
		self.assertIsNone(row["locked_by"])
		self.assertIsNone(row["claim_token"])
		self.assertIsNone(row["locked_at"])
		self.assertIsNone(row["lease_expires_at"])
		self.assertEqual(int(row["fence_version"]), 2)  # 0 -> 1 (claim) -> 2 (retry transition)
		self.assertIn("DB_DEADLOCK", row["error_log"])
		self.assertFalse(frappe.db.exists("POS Opening Entry", open_dict["name"]))

	# ------------------------------------------------------------------
	# Test 3: Bounded exponential backoff with jitter
	# ------------------------------------------------------------------
	def test_03_exponential_backoff_with_jitter_respects_bounds(self) -> None:
		policy = Stage2RetryPolicy(
			max_retries=10,
			base_delay_seconds=5.0,
			min_delay_seconds=5.0,
			max_delay_seconds=60.0,
			jitter_ratio=0.2,
		)
		rng = random.Random(42)

		samples_a1 = [compute_stage2_retry_delay_seconds(1, policy=policy, rng=rng) for _ in range(25)]
		samples_a2 = [compute_stage2_retry_delay_seconds(2, policy=policy, rng=rng) for _ in range(25)]
		samples_a3 = [compute_stage2_retry_delay_seconds(3, policy=policy, rng=rng) for _ in range(25)]
		samples_a8 = [compute_stage2_retry_delay_seconds(8, policy=policy, rng=rng) for _ in range(25)]

		# Strict bounds: never < min_delay, never > max_delay
		for group in (samples_a1, samples_a2, samples_a3, samples_a8):
			self.assertTrue(all(5.0 <= d <= 60.0 for d in group))
		# Exponential growth on average & capped at max_delay
		self.assertLess(sum(samples_a1) / len(samples_a1), sum(samples_a2) / len(samples_a2))
		self.assertLess(sum(samples_a2) / len(samples_a2), sum(samples_a3) / len(samples_a3))
		self.assertTrue(all(48.0 <= d <= 60.0 for d in samples_a8))
		# Non-degenerate jitter present
		self.assertGreater(len(set(round(d, 4) for d in samples_a3)), 1)

	# ------------------------------------------------------------------
	# Test 4: Event NOT reclaimed before next_retry_at, eligible at/after
	# ------------------------------------------------------------------
	def test_04_event_not_reclaimed_before_next_retry_at_and_eligible_after(self) -> None:
		open_dict = self._opening_doc_dict(suffix="T04")
		eid = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=open_dict["name"], doc_dict=open_dict, stage2_priority=10,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 14, 10, 0)
		policy = Stage2RetryPolicy(max_retries=5, base_delay_seconds=30.0, min_delay_seconds=30.0, max_delay_seconds=300.0, jitter_ratio=0.0)

		with patch(
			"jk_sync.sync.stage2_worker.process_claimed_stage2_event",
			side_effect=frappe.QueryTimeoutError(pymysql.OperationalError(1205, "Lock wait timeout")),
		):
			r1 = run_stage2_worker_pass(worker_id=self._new_worker("T04_1"), retry_policy=policy, branch_ids=[self.branch_1], now=t0)
		self.assertEqual(r1.retried_count, 1)
		next_at = frappe.db.get_value("Branch Sync Inbox", eid, "next_retry_at")
		self.assertEqual(next_at, t0 + timedelta(seconds=30))

		# Before retry time (t0 + 29s): MUST NOT be claimed (zero retry spin!)
		r_early = run_stage2_worker_pass(
			worker_id=self._new_worker("T04_EARLY"),
			retry_policy=policy,
			branch_ids=[self.branch_1],
			now=t0 + timedelta(seconds=29),
		)
		self.assertEqual(r_early.claimed_count, 0)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid, "retry_count")), 1)

		# At retry time (t0 + 30s): eligible, reclaimed, processed cleanly!
		r_due = run_stage2_worker_pass(
			worker_id=self._new_worker("T04_DUE"),
			retry_policy=policy,
			branch_ids=[self.branch_1],
			now=t0 + timedelta(seconds=30),
		)
		self.assertEqual(r_due.claimed_count, 1)
		self.assertEqual(r_due.completed_count, 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "PROCESSED")
		# Retry history preserved (never reset on reclaim!)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid, "retry_count")), 1)

	# ------------------------------------------------------------------
	# Test 5: Retry metadata cleared cleanly on eventual success
	# ------------------------------------------------------------------
	def test_05_retry_metadata_cleared_after_eventual_success(self) -> None:
		open_dict = self._opening_doc_dict(suffix="T05")
		inv_dict = self._invoice_doc_dict(opening_name=open_dict["name"], suffix="T05")
		self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=open_dict["name"], doc_dict=open_dict, stage2_priority=10,
		)
		eid_inv = self._enqueue_inbox(
			branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice",
			source_docname=inv_dict["name"], doc_dict=inv_dict, stage2_priority=20,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 14, 20, 0)
		policy = Stage2RetryPolicy(max_retries=5, base_delay_seconds=10.0, min_delay_seconds=10.0, max_delay_seconds=60.0, jitter_ratio=0.0)

		# Pass 1: Process Opening only
		r_open = run_stage2_worker_pass(worker_id=self._new_worker("T05_O"), batch_size=1, retry_policy=policy, branch_ids=[self.branch_1], now=t0)
		self.assertEqual(r_open.completed_count, 1)

		# Pass 2 & 3: Invoice hits transient failures twice
		for step, offset in ((1, 1), (2, 15)):
			with patch(
				"jk_sync.sync.stage2_worker.process_claimed_stage2_event",
				side_effect=frappe.QueryDeadlockError(pymysql.OperationalError(1213, f"deadlock #{step}")),
			):
				rf = run_stage2_worker_pass(
					worker_id=self._new_worker(f"T05_F{step}"),
					batch_size=1,
					retry_policy=policy,
					branch_ids=[self.branch_1],
					now=t0 + timedelta(seconds=offset),
				)
			self.assertEqual(rf.retried_count, 1)

		pre = frappe.db.get_value("Branch Sync Inbox", eid_inv, ["status", "retry_count", "next_retry_at", "failed_stage"], as_dict=True)
		self.assertEqual(pre["status"], "STAGE2_RETRY_WAIT")
		self.assertEqual(int(pre["retry_count"]), 2)
		self.assertIsNotNone(pre["next_retry_at"])
		self.assertEqual(pre["failed_stage"], "STAGE2")

		# Pass 4: Invoice succeeds at next_retry_at -> STAGE2_DONE with stale metadata cleared!
		r_ok = run_stage2_worker_pass(
			worker_id=self._new_worker("T05_OK"),
			batch_size=1,
			retry_policy=policy,
			branch_ids=[self.branch_1],
			now=pre["next_retry_at"] + timedelta(seconds=1),
		)
		self.assertEqual(r_ok.completed_count, 1)
		post = frappe.db.get_value("Branch Sync Inbox", eid_inv, ["status", "retry_count", "next_retry_at", "failed_stage"], as_dict=True)
		self.assertEqual(post["status"], "STAGE2_DONE")
		self.assertEqual(int(post["retry_count"]), 2)
		self.assertIsNone(post["next_retry_at"])
		self.assertIsNone(post["failed_stage"])

	# ------------------------------------------------------------------
	# Test 6: Max retry exhaustion -> atomic DEAD_LETTER + anchor + L10 propagation
	# ------------------------------------------------------------------
	def test_06_max_retries_exhaustion_transitions_to_dead_letter_and_propagates_l10(self) -> None:
		open_dict = self._opening_doc_dict(suffix="T06")
		inv_dict = self._invoice_doc_dict(opening_name=open_dict["name"], suffix="T06")
		eid_root = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=open_dict["name"], doc_dict=open_dict, stage2_priority=10,
		)
		eid_child = self._enqueue_inbox(
			branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice",
			source_docname=inv_dict["name"], doc_dict=inv_dict, stage2_priority=20, unmet_stage2_deps=1,
		)
		self._add_dependency(event_id=eid_child, depends_on_doctype="POS Opening Entry", depends_on_name=open_dict["name"])
		frappe.db.commit()

		t = datetime(2026, 12, 3, 14, 30, 0)
		policy = Stage2RetryPolicy(max_retries=3, base_delay_seconds=5.0, min_delay_seconds=5.0, max_delay_seconds=60.0, jitter_ratio=0.0)

		# Attempts 1 and 2 -> STAGE2_RETRY_WAIT (no anchor poisoning, child still RECEIVED)
		for attempt in (1, 2):
			with patch(
				"jk_sync.sync.stage2_worker.process_claimed_stage2_event",
				side_effect=frappe.QueryDeadlockError(pymysql.OperationalError(1213, f"deadlock {attempt}")),
			):
				res = run_stage2_worker_pass(worker_id=self._new_worker(f"T06_{attempt}"), retry_policy=policy, branch_ids=[self.branch_1], now=t)
			self.assertEqual(res.retried_count, 1)
			self.assertEqual(res.dead_lettered_count, 0)
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_root, "status"), "STAGE2_RETRY_WAIT")
			self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid_root, "retry_count")), attempt)
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_child, "status"), "RECEIVED")
			t = frappe.db.get_value("Branch Sync Inbox", eid_root, "next_retry_at") + timedelta(seconds=1)

		# Attempt 3 hits max_retries=3 -> DEAD_LETTER + anchor + L10 propagation blocks child!
		with patch(
			"jk_sync.sync.stage2_worker.process_claimed_stage2_event",
			side_effect=frappe.QueryDeadlockError(pymysql.OperationalError(1213, "deadlock 3")),
		):
			res3 = run_stage2_worker_pass(worker_id=self._new_worker("T06_3"), retry_policy=policy, branch_ids=[self.branch_1], now=t)

		self.assertEqual(res3.dead_lettered_count, 1)
		self.assertEqual(res3.retried_count, 0)
		self.assertGreaterEqual(res3.dlq_propagation_batches_run, 1)
		self.assertEqual(res3.dlq_propagation_transitioned_count, 1)

		root_row = frappe.db.get_value("Branch Sync Inbox", eid_root, ["status", "retry_count", "next_retry_at", "error_log"], as_dict=True)
		self.assertEqual(root_row["status"], "DEAD_LETTER")
		self.assertEqual(int(root_row["retry_count"]), 3)
		self.assertIsNone(root_row["next_retry_at"])
		self.assertIn("MAX_RETRIES_EXHAUSTED:3/3", root_row["error_log"])

		anchor = frappe.db.sql(
			"SELECT `own_dead_letter_event_id`, `blocked_by_upstream` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
			(make_anchor_doc_key("POS Opening Entry", open_dict["name"]),),
			as_dict=True,
		)[0]
		self.assertEqual(anchor["own_dead_letter_event_id"], eid_root)
		self.assertEqual(int(anchor["blocked_by_upstream"]), 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_child, "status"), "BLOCKED_BY_DEPENDENCY")

	# ------------------------------------------------------------------
	# Test 7: Permanent failure -> immediate atomic DEAD_LETTER + anchor + L10
	# ------------------------------------------------------------------
	def test_07_permanent_failure_atomically_updates_inbox_anchor_and_propagates_l10(self) -> None:
		open_dict = self._opening_doc_dict(suffix="T07")
		eid_open = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=open_dict["name"], doc_dict=open_dict, stage2_priority=10,
		)
		frappe.db.commit()
		t0 = datetime(2026, 12, 3, 14, 40, 0)
		r_open = run_stage2_worker_pass(worker_id=self._new_worker("T07_O"), branch_ids=[self.branch_1], now=t0)
		self.assertEqual(r_open.completed_count, 1)

		# Multi-warehouse POS Invoice -> real Phase 1D MultiWarehouseNotAllowedError (PERMANENT!)
		bad_inv = self._invoice_doc_dict(
			opening_name=open_dict["name"],
			suffix="T07_BAD",
			items=[
				{"item_code": self.item_a, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
				{"item_code": self.item_b, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_B},
			],
		)
		eid_bad = self._enqueue_inbox(
			branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice",
			source_docname=bad_inv["name"], doc_dict=bad_inv, stage2_priority=20,
		)
		# Downstream closing event depending on bad_inv
		close_name = f"{self.branch_1}-CLO-{self._run_tag}-T07"
		self._pos_closings.append(close_name)
		eid_close = self._enqueue_inbox(
			branch_seq_id=3, event_type="POS Closing", source_doctype="POS Closing Entry",
			source_docname=close_name, doc_dict={"doctype": "POS Closing Entry", "name": close_name},
			stage2_priority=40, unmet_stage2_deps=1,
		)
		self._add_dependency(event_id=eid_close, depends_on_doctype="POS Invoice", depends_on_name=bad_inv["name"], required_stage="PROCESSED")
		frappe.db.commit()

		r_bad = run_stage2_worker_pass(worker_id=self._new_worker("T07_B"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=2))
		self.assertEqual(r_bad.dead_lettered_count, 1)
		self.assertEqual(r_bad.retried_count, 0)
		self.assertEqual(r_bad.dlq_propagation_transitioned_count, 1)
		self.assertFalse(frappe.db.exists("POS Invoice", bad_inv["name"]))

		bad_row = frappe.db.get_value("Branch Sync Inbox", eid_bad, ["status", "retry_count", "failed_stage", "error_log"], as_dict=True)
		self.assertEqual(bad_row["status"], "DEAD_LETTER")
		self.assertEqual(int(bad_row["retry_count"]), 0)
		self.assertEqual(bad_row["failed_stage"], "STAGE2")
		self.assertIn("MULTI_WAREHOUSE_NOT_ALLOWED", bad_row["error_log"])

		anchor = frappe.db.sql(
			"SELECT `own_dead_letter_event_id`, `blocked_by_upstream` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
			(make_anchor_doc_key("POS Invoice", bad_inv["name"]),),
			as_dict=True,
		)[0]
		self.assertEqual(anchor["own_dead_letter_event_id"], eid_bad)
		self.assertEqual(int(anchor["blocked_by_upstream"]), 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_close, "status"), "BLOCKED_BY_DEPENDENCY")

	# ------------------------------------------------------------------
	# Test 8: Retryable failure does NOT mark anchor failed or enqueue DLQ
	# ------------------------------------------------------------------
	def test_08_retryable_failure_does_not_poison_anchor_or_trigger_dlq(self) -> None:
		open_dict = self._opening_doc_dict(suffix="T08")
		eid = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=open_dict["name"], doc_dict=open_dict, stage2_priority=10,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 14, 50, 0)
		policy = Stage2RetryPolicy(max_retries=5, base_delay_seconds=5.0, min_delay_seconds=5.0, max_delay_seconds=60.0, jitter_ratio=0.0)

		for idx, err in enumerate((
			frappe.QueryTimeoutError(pymysql.OperationalError(1205, "lock wait")),
			frappe.LinkValidationError("Missing linked record"),
			RuntimeError("temporary unexpected failure"),
		), start=1):
			with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=err):
				res = run_stage2_worker_pass(
					worker_id=self._new_worker(f"T08_{idx}"),
					retry_policy=policy,
					branch_ids=[self.branch_1],
					now=t0 + timedelta(seconds=idx * 60),
				)
			self.assertEqual(res.retried_count, 1)
			self.assertEqual(res.dlq_propagation_batches_run, 0)
			self.assertEqual(
				frappe.db.sql(
					"SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
					(make_anchor_doc_key("POS Opening Entry", open_dict["name"]),),
				)[0][0],
				0,
			)
			self.assertEqual(
				frappe.db.sql(
					"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` = %s",
					(open_dict["name"],),
				)[0][0],
				0,
			)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid, "retry_count")), 3)

	# ------------------------------------------------------------------
	# Test 9: Duplicate failure & duplicate DLQ handling never double-counts
	# ------------------------------------------------------------------
	def test_09_duplicate_failure_and_dlq_handling_idempotent(self) -> None:
		d1 = self._opening_doc_dict(suffix="T09_R")
		eid_r = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d1["name"], doc_dict=d1, stage2_priority=10,
		)
		d2 = self._opening_doc_dict(suffix="T09_P")
		eid_p1 = self._enqueue_inbox(
			branch_seq_id=2, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d2["name"], doc_dict=d2, stage2_priority=10,
		)
		eid_p2 = self._enqueue_inbox(
			branch_seq_id=3, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d2["name"], doc_dict=d2, stage2_priority=10,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 15, 0, 0)
		w = self._new_worker("T09")
		batch = claim_next_stage2_batch(worker_id=w, batch_size=5, lease_ttl_seconds=60, now=t0, branch_ids=[self.branch_1])
		self.assertIsNotNone(batch)
		ev_map = {e.event_id: e for e in batch.events}
		try:
			# Subcase A: Duplicate retryable failure call with same fence_version -> increments ONCE!
			f1 = handle_claimed_stage2_event_failure(
				eid_r, frappe.QueryDeadlockError("deadlock"),
				worker_id=w, claim_token=batch.claim_token, expected_fence_version=ev_map[eid_r].fence_version, now=t0,
			)
			f2 = handle_claimed_stage2_event_failure(
				eid_r, frappe.QueryDeadlockError("deadlock"),
				worker_id=w, claim_token=batch.claim_token, expected_fence_version=ev_map[eid_r].fence_version, now=t0,
			)
			self.assertEqual(f1.outcome, "RETRY_SCHEDULED")
			self.assertEqual(f2.outcome, "FENCING_LOST")
			self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid_r, "retry_count")), 1)

			# Subcase B: Duplicate permanent DLQ call on same event AND second event on same root doc -> 1 L10 row!
			p1a = handle_claimed_stage2_event_failure(
				eid_p1, Stage2PermanentError("BAD", "bad payload"),
				worker_id=w, claim_token=batch.claim_token, expected_fence_version=ev_map[eid_p1].fence_version, now=t0,
			)
			p1b = handle_claimed_stage2_event_failure(
				eid_p1, Stage2PermanentError("BAD", "bad payload"),
				worker_id=w, claim_token=batch.claim_token, expected_fence_version=ev_map[eid_p1].fence_version, now=t0,
			)
			p2 = handle_claimed_stage2_event_failure(
				eid_p2, Stage2PermanentError("BAD", "bad payload"),
				worker_id=w, claim_token=batch.claim_token, expected_fence_version=ev_map[eid_p2].fence_version, now=t0,
			)
			self.assertEqual(p1a.outcome, "DEAD_LETTER_PERMANENT")
			self.assertTrue(p1a.dlq_propagation_enqueued)
			self.assertEqual(p1b.outcome, "FENCING_LOST")
			self.assertEqual(p2.outcome, "DEAD_LETTER_PERMANENT")
			self.assertFalse(p2.dlq_propagation_enqueued)
		finally:
			release_stage2_worker_lease(w, batch.claim_token)

		l10_cnt = frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` = %s AND `status` = 'PENDING'",
			(d2["name"],),
		)[0][0]
		self.assertEqual(l10_cnt, 1)

	# ------------------------------------------------------------------
	# Test 10: Stale worker cannot retry or dead-letter reclaimed event
	# ------------------------------------------------------------------
	def test_10_stale_worker_cannot_retry_or_dead_letter_reclaimed_event(self) -> None:
		d = self._opening_doc_dict(suffix="T10")
		eid = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d["name"], doc_dict=d, stage2_priority=10,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 15, 10, 0)
		w1 = self._new_worker("T10_STALE")
		b1 = claim_next_stage2_batch(worker_id=w1, batch_size=1, lease_ttl_seconds=10, now=t0, branch_ids=[self.branch_1])
		self.assertIsNotNone(b1)

		# Expire -> recover -> Worker 2 reclaims cleanly
		t_exp = t0 + timedelta(seconds=20)
		recover_expired_stage2_inbox_leases(now=t_exp, branch_ids=[self.branch_1])
		w2 = self._new_worker("T10_LIVE")
		b2 = claim_next_stage2_batch(worker_id=w2, batch_size=1, lease_ttl_seconds=300, now=t_exp + timedelta(seconds=1), branch_ids=[self.branch_1])
		self.assertIsNotNone(b2)

		try:
			r_stale_retry = handle_claimed_stage2_event_failure(
				eid, frappe.QueryDeadlockError("stale deadlock"),
				worker_id=w1, claim_token=b1.claim_token, expected_fence_version=b1.events[0].fence_version,
				now=t_exp + timedelta(seconds=2),
			)
			r_stale_dlq = handle_claimed_stage2_event_failure(
				eid, Stage2PermanentError("BAD", "stale permanent"),
				worker_id=w1, claim_token=b1.claim_token, expected_fence_version=b1.events[0].fence_version,
				now=t_exp + timedelta(seconds=2),
			)
			self.assertEqual(r_stale_retry.outcome, "FENCING_LOST")
			self.assertEqual(r_stale_dlq.outcome, "FENCING_LOST")

			# Worker 2's ownership, status, retry_count, fence_version, and L7/L10 remain completely intact!
			row = frappe.db.get_value(
				"Branch Sync Inbox", eid, ["status", "locked_by", "claim_token", "fence_version", "retry_count"], as_dict=True
			)
			self.assertEqual(row["status"], "STAGE2_PROCESSING")
			self.assertEqual(row["locked_by"], w2)
			self.assertEqual(row["claim_token"], b2.claim_token)
			self.assertEqual(int(row["fence_version"]), b2.events[0].fence_version)
			self.assertEqual(int(row["retry_count"]), 1)  # Only from recovery, NOT incremented by stale w1
			self.assertEqual(
				frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Opening Entry", d["name"]),))[0][0],
				0,
			)
			self.assertEqual(
				frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` = %s", (d["name"],))[0][0],
				0,
			)
		finally:
			release_stage2_worker_lease(w1, b1.claim_token)
			release_stage2_worker_lease(w2, b2.claim_token)

	# ------------------------------------------------------------------
	# Test 11: FencingLostError does not let stale worker overwrite current owner
	# ------------------------------------------------------------------
	def test_11_fencing_lost_error_never_overwrites_current_owner_state(self) -> None:
		d = self._opening_doc_dict(suffix="T11")
		eid = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d["name"], doc_dict=d, stage2_priority=10,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 15, 20, 0)
		w1 = self._new_worker("T11_W1")
		w2 = self._new_worker("T11_W2")

		# Simulate Worker 2 taking over mid-flight while Worker 1 is in process_claimed_stage2_event
		stolen = [False]

		def _steal_then_process(*args, **kwargs):
			if not stolen[0]:
				stolen[0] = True
				# Expire & let Worker 2 claim and complete while Worker 1 is paused!
				frappe.db.sql(
					"UPDATE `tabBranch Sync Inbox` SET `lease_expires_at` = %s WHERE `name` = %s",
					(t0 - timedelta(seconds=1), eid),
				)
				frappe.db.commit()
				recover_expired_stage2_inbox_leases(now=t0 + timedelta(seconds=1), branch_ids=[self.branch_1])
				res_w2 = run_stage2_worker_pass(worker_id=w2, batch_size=1, branch_ids=[self.branch_1], now=t0 + timedelta(seconds=2))
				self.assertEqual(res_w2.completed_count, 1)
			return real_process_claimed_stage2_event(*args, **kwargs)

		with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=_steal_then_process):
			res_w1 = run_stage2_worker_pass(worker_id=w1, batch_size=1, branch_ids=[self.branch_1], now=t0)

		self.assertEqual(res_w1.fencing_lost_count, 1)
		self.assertEqual(res_w1.retried_count, 0)
		self.assertEqual(res_w1.dead_lettered_count, 0)
		self.assertTrue(res_w1.worker_lease_released)
		# Worker 2's PROCESSED state is completely untouched!
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "PROCESSED")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", d["name"], "docstatus"), 1)

	# ------------------------------------------------------------------
	# Test 12: Stage2RetryableDependencyError preserves Step 3 deferral without double-counting
	# ------------------------------------------------------------------
	def test_12_retryable_dependency_preserves_step3_deferral_without_retry_increment(self) -> None:
		open_dict = self._opening_doc_dict(suffix="T12")
		inv_dict = self._invoice_doc_dict(opening_name=open_dict["name"], suffix="T12")

		# Enqueue ONLY the POS Invoice first (POS Opening Entry has not arrived yet)
		eid_inv = self._enqueue_inbox(
			branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice",
			source_docname=inv_dict["name"], doc_dict=inv_dict, stage2_priority=20,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 15, 30, 0)
		r1 = run_stage2_worker_pass(worker_id=self._new_worker("T12_1"), branch_ids=[self.branch_1], now=t0)
		self.assertEqual(r1.deferred_count, 1)
		self.assertEqual(r1.retried_count, 0)
		self.assertEqual(r1.dead_lettered_count, 0)

		inv_row = frappe.db.get_value("Branch Sync Inbox", eid_inv, ["status", "retry_count", "unmet_stage2_deps"], as_dict=True)
		self.assertEqual(inv_row["status"], "RECEIVED")
		self.assertEqual(int(inv_row["retry_count"]), 0)  # NOT counted as a retry failure!
		self.assertEqual(int(inv_row["unmet_stage2_deps"]), 1)

		# Now POS Opening arrives -> worker pass processes Opening AND drains recompute for eid_inv!
		self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=open_dict["name"], doc_dict=open_dict, stage2_priority=10,
		)
		frappe.db.commit()
		r2 = run_stage2_worker_pass(worker_id=self._new_worker("T12_2"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=1))
		self.assertEqual(r2.completed_count, 1)
		self.assertEqual(r2.recompute_drained_count, 1)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid_inv, "unmet_stage2_deps")), 0)

		# Next pass claims and completes the unblocked POS Invoice cleanly!
		r3 = run_stage2_worker_pass(worker_id=self._new_worker("T12_3"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=2))
		self.assertEqual(r3.completed_count, 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_inv, "status"), "STAGE2_DONE")

	# ------------------------------------------------------------------
	# Test 13: One event failure does NOT stop independent events in same batch
	# ------------------------------------------------------------------
	def test_13_independent_events_processed_when_sibling_fails_in_batch(self) -> None:
		d_perm = self._opening_doc_dict(suffix="T13_PERM")
		d_perm["pos_profile"] = "NON_EXISTENT_PROFILE_999"  # Triggers real Stage2PermanentError
		d_retry = self._opening_doc_dict(suffix="T13_RETRY")
		d_ok = self._opening_doc_dict(suffix="T13_OK")

		eid_perm = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d_perm["name"], doc_dict=d_perm, stage2_priority=10,
		)
		eid_retry = self._enqueue_inbox(
			branch_seq_id=2, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d_retry["name"], doc_dict=d_retry, stage2_priority=10,
		)
		eid_ok = self._enqueue_inbox(
			branch_seq_id=3, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d_ok["name"], doc_dict=d_ok, stage2_priority=10,
		)
		frappe.db.commit()

		def _selective_process(event_id, **kwargs):
			if event_id == eid_retry:
				raise frappe.QueryDeadlockError(pymysql.OperationalError(1213, "transient deadlock"))
			return real_process_claimed_stage2_event(event_id, **kwargs)

		t0 = datetime(2026, 12, 3, 15, 40, 0)
		with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=_selective_process):
			res = run_stage2_worker_pass(worker_id=self._new_worker("T13"), batch_size=5, branch_ids=[self.branch_1], now=t0)

		self.assertEqual(res.claimed_count, 3)
		self.assertEqual(res.dead_lettered_count, 1)
		self.assertEqual(res.retried_count, 1)
		self.assertEqual(res.completed_count, 1)
		self.assertTrue(res.worker_lease_released)

		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_perm, "status"), "DEAD_LETTER")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_retry, "status"), "STAGE2_RETRY_WAIT")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_ok, "status"), "PROCESSED")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", d_ok["name"], "docstatus"), 1)

	# ------------------------------------------------------------------
	# Test 14: Worker-wide infra failure aborts pass & releases remaining events
	# ------------------------------------------------------------------
	def test_14_worker_wide_infra_failure_aborts_pass_and_releases_unattempted(self) -> None:
		docs = [self._opening_doc_dict(suffix=f"T14_{i}") for i in range(1, 4)]
		eids = [
			self._enqueue_inbox(
				branch_seq_id=i, event_type="POS Opening", source_doctype="POS Opening Entry",
				source_docname=d["name"], doc_dict=d, stage2_priority=10,
			)
			for i, d in enumerate(docs, start=1)
		]
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 15, 50, 0)
		with patch(
			"jk_sync.sync.stage2_worker.process_claimed_stage2_event",
			side_effect=frappe.InReadOnlyMode("Site in maintenance read-only mode"),
		):
			res = run_stage2_worker_pass(worker_id=self._new_worker("T14"), batch_size=5, branch_ids=[self.branch_1], now=t0)

		self.assertTrue(res.aborted_due_to_infra_error)
		self.assertEqual(res.processed_count, 1)
		self.assertEqual(res.retried_count, 1)
		self.assertEqual(res.released_unprocessed_count, 2)
		self.assertTrue(res.worker_lease_released)

		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eids[0], "status"), "STAGE2_RETRY_WAIT")
		for rem_eid in eids[1:]:
			row = frappe.db.get_value("Branch Sync Inbox", rem_eid, ["status", "retry_count", "locked_by"], as_dict=True)
			self.assertEqual(row["status"], "RECEIVED")
			self.assertEqual(int(row["retry_count"]), 0)
			self.assertIsNone(row["locked_by"])

	# ------------------------------------------------------------------
	# Test 15: Empty worker pass exits cleanly
	# ------------------------------------------------------------------
	def test_15_empty_worker_pass_exits_cleanly(self) -> None:
		w = self._new_worker("T15_EMPTY")
		res = run_stage2_worker_pass(worker_id=w, branch_ids=[self.branch_1])
		self.assertEqual(res.claimed_count, 0)
		self.assertEqual(res.processed_count, 0)
		self.assertIsNone(res.branch_id)
		self.assertIsNone(res.claim_token)
		self.assertTrue(res.worker_lease_released)
		self.assertEqual(res.events, ())
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` = %s", (w,))[0][0],
			0,
		)

	# ------------------------------------------------------------------
	# Test 16: Worker pass respects configured batch size AND time budget bounds
	# ------------------------------------------------------------------
	def test_16_worker_pass_respects_batch_size_and_time_budget(self) -> None:
		docs = [self._opening_doc_dict(suffix=f"T16_{i}") for i in range(1, 6)]
		eids = [
			self._enqueue_inbox(
				branch_seq_id=i, event_type="POS Opening", source_doctype="POS Opening Entry",
				source_docname=d["name"], doc_dict=d, stage2_priority=10,
			)
			for i, d in enumerate(docs, start=1)
		]
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 16, 0, 0)

		# Subcase A: batch_size=2 claims and processes strictly 2 of 5
		r_batch = run_stage2_worker_pass(worker_id=self._new_worker("T16_B"), batch_size=2, branch_ids=[self.branch_1], now=t0)
		self.assertEqual(r_batch.claimed_count, 2)
		self.assertEqual(r_batch.completed_count, 2)
		self.assertFalse(r_batch.stopped_due_to_time_budget)

		# Subcase B: remaining 3 claimed with batch_size=3, max_duration_seconds=5.0;
		# clock jumps +6s after first event -> stops cleanly and releases remaining 2!
		clock_val = [t0 + timedelta(seconds=10)]

		def _clock() -> datetime:
			return clock_val[0]

		def _timed_process(*args, **kwargs):
			out = real_process_claimed_stage2_event(*args, **kwargs)
			clock_val[0] = clock_val[0] + timedelta(seconds=6)
			return out

		with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=_timed_process):
			r_time = run_stage2_worker_pass(
				worker_id=self._new_worker("T16_T"),
				batch_size=3,
				max_duration_seconds=5.0,
				branch_ids=[self.branch_1],
				clock=_clock,
			)

		self.assertEqual(r_time.claimed_count, 3)
		self.assertEqual(r_time.processed_count, 1)
		self.assertEqual(r_time.completed_count, 1)
		self.assertTrue(r_time.stopped_due_to_time_budget)
		self.assertEqual(r_time.released_unprocessed_count, 2)
		self.assertTrue(r_time.worker_lease_released)

		# Unattempted events #4 and #5 are immediately RECEIVED with retry_count=0
		for eid in eids[3:]:
			row = frappe.db.get_value("Branch Sync Inbox", eid, ["status", "retry_count", "locked_by"], as_dict=True)
			self.assertEqual(row["status"], "RECEIVED")
			self.assertEqual(int(row["retry_count"]), 0)
			self.assertIsNone(row["locked_by"])

	# ------------------------------------------------------------------
	# Test 17: Worker lease is released after success, retry failure, permanent failure & unexpected error
	# ------------------------------------------------------------------
	def test_17_worker_lease_released_on_success_and_all_failure_modes(self) -> None:
		t0 = datetime(2026, 12, 3, 16, 10, 0)
		for idx, (label, exc_to_raise) in enumerate(
			[
				("OK", None),
				("RETRY", frappe.QueryDeadlockError("deadlock")),
				("PERM", Stage2PermanentError("BAD", "permanent")),
				("UNEXP", RuntimeError("unexpected crash")),
			],
			start=1,
		):
			d = self._opening_doc_dict(suffix=f"T17_{label}")
			self._enqueue_inbox(
				branch_seq_id=idx, event_type="POS Opening", source_doctype="POS Opening Entry",
				source_docname=d["name"], doc_dict=d, stage2_priority=10,
			)
			frappe.db.commit()
			w = self._new_worker(f"T17_{label}")
			if exc_to_raise is None:
				res = run_stage2_worker_pass(worker_id=w, batch_size=1, branch_ids=[self.branch_1], now=t0 + timedelta(seconds=idx))
			else:
				with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=exc_to_raise):
					res = run_stage2_worker_pass(worker_id=w, batch_size=1, branch_ids=[self.branch_1], now=t0 + timedelta(seconds=idx))
			self.assertTrue(res.worker_lease_released)
			self.assertEqual(
				frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` = %s", (w,))[0][0],
				0,
			)

	# ------------------------------------------------------------------
	# Test 18: Fenced inter-event batch lease renewal & stale renewal rejection
	# ------------------------------------------------------------------
	def test_18_fenced_inter_event_lease_renewal_and_expiry_race_protection(self) -> None:
		d1 = self._opening_doc_dict(suffix="T18_1")
		d2 = self._opening_doc_dict(suffix="T18_2")
		eid1 = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d1["name"], doc_dict=d1, stage2_priority=10,
		)
		eid2 = self._enqueue_inbox(
			branch_seq_id=2, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d2["name"], doc_dict=d2, stage2_priority=10,
		)
		frappe.db.commit()

		# Subcase A: Inter-event renewal extends event #2 lease before expiry so both complete!
		t0 = datetime(2026, 12, 3, 16, 20, 0)
		clock_val = [t0]

		def _clock() -> datetime:
			return clock_val[0]

		def _slow_each_event(event_id, **kwargs):
			out = real_process_claimed_stage2_event(event_id, **kwargs)
			# Each event takes 7s; initial lease_ttl is 10s, renew_threshold is 5s.
			# After event #1 finishes at t0+7s (3s left <= 5s), renewal extends lease to t0+17s,
			# so event #2 finishing at t0+14s (< t0+17s) succeeds!
			clock_val[0] = clock_val[0] + timedelta(seconds=7)
			return out

		with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=_slow_each_event):
			res = run_stage2_worker_pass(
				worker_id=self._new_worker("T18_RENEW"),
				batch_size=2,
				lease_ttl_seconds=10,
				renew_threshold_seconds=5.0,
				max_duration_seconds=60.0,
				branch_ids=[self.branch_1],
				clock=_clock,
			)

		self.assertEqual(res.completed_count, 2)
		self.assertEqual(res.lease_renewals, 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid1, "status"), "PROCESSED")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid2, "status"), "PROCESSED")

		# Subcase B: Stale/expired worker CANNOT renew an expired or recovered lease!
		d3 = self._opening_doc_dict(suffix="T18_3")
		eid3 = self._enqueue_inbox(
			branch_seq_id=3, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d3["name"], doc_dict=d3, stage2_priority=10,
		)
		frappe.db.commit()

		w_stale = self._new_worker("T18_STALE")
		t_claim = datetime(2026, 12, 3, 16, 25, 0)
		b_stale = claim_next_stage2_batch(worker_id=w_stale, batch_size=1, lease_ttl_seconds=10, now=t_claim, branch_ids=[self.branch_1])
		self.assertIsNotNone(b_stale)
		try:
			# Attempt renewal AFTER lease expiry (before recovery even runs!) -> MUST raise FencingLostError
			with self.assertRaises(FencingLostError):
				renew_stage2_batch_lease(
					worker_id=w_stale,
					claim_token=b_stale.claim_token,
					event_fences={eid3: b_stale.events[0].fence_version},
					lease_ttl_seconds=30,
					now=t_claim + timedelta(seconds=11),
				)
			# Now run recovery -> renewal MUST also fail cleanly
			recover_expired_stage2_inbox_leases(now=t_claim + timedelta(seconds=12), branch_ids=[self.branch_1])
			with self.assertRaises(FencingLostError):
				renew_stage2_batch_lease(
					worker_id=w_stale,
					claim_token=b_stale.claim_token,
					event_fences={eid3: b_stale.events[0].fence_version},
					lease_ttl_seconds=30,
					now=t_claim + timedelta(seconds=13),
				)
		finally:
			release_stage2_worker_lease(w_stale, b_stale.claim_token)

	# ------------------------------------------------------------------
	# Test 19: Lease expiry during long-running doc processing cannot permit stale completion
	# ------------------------------------------------------------------
	def test_19_lease_expiry_during_long_running_processing_prevents_stale_completion(self) -> None:
		d = self._opening_doc_dict(suffix="T19")
		eid = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d["name"], doc_dict=d, stage2_priority=10,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 16, 30, 0)
		clock_val = [t0]

		def _clock() -> datetime:
			return clock_val[0]

		def _outlive_lease(parsed):
			out = real_execute_doctype_handler_in_tx(parsed)
			# Document processing takes 15s while lease_ttl was only 10s!
			clock_val[0] = t0 + timedelta(seconds=15)
			return out

		w = self._new_worker("T19_LONG")
		with patch("jk_sync.sync.stage2_processor._execute_doctype_handler_in_tx", side_effect=_outlive_lease):
			res = run_stage2_worker_pass(
				worker_id=w,
				batch_size=1,
				lease_ttl_seconds=10,
				max_duration_seconds=60.0,
				branch_ids=[self.branch_1],
				clock=_clock,
			)

		self.assertEqual(res.completed_count, 0)
		self.assertEqual(res.fencing_lost_count, 1)
		self.assertTrue(res.aborted_due_to_lease_loss)
		self.assertTrue(res.worker_lease_released)
		self.assertFalse(frappe.db.exists("POS Opening Entry", d["name"]))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "STAGE2_PROCESSING")
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Opening Entry", d["name"]),))[0][0],
			0,
		)

	# ------------------------------------------------------------------
	# Test 20: Unexpected exception preserves redacted diagnostics & never marks success
	# ------------------------------------------------------------------
	def test_20_unexpected_exception_preserves_diagnostics_and_never_marks_success(self) -> None:
		d = self._opening_doc_dict(suffix="T20")
		eid = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d["name"], doc_dict=d, stage2_priority=10,
		)
		frappe.db.commit()

		err_log_before = frappe.db.count("Error Log")
		t0 = datetime(2026, 12, 3, 16, 40, 0)

		def _explode(*_args, **_kwargs):
			raise RuntimeError("Unexpected bug api_secret=SECRET_VALUE_42 Bearer tok_99887766")

		with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=_explode):
			res = run_stage2_worker_pass(worker_id=self._new_worker("T20"), branch_ids=[self.branch_1], now=t0)

		self.assertEqual(res.completed_count, 0)
		self.assertEqual(res.retried_count, 1)
		self.assertEqual(res.dead_lettered_count, 0)
		self.assertEqual(res.unexpected_error_count, 1)
		self.assertEqual(frappe.db.count("Error Log"), err_log_before)

		row = frappe.db.get_value("Branch Sync Inbox", eid, ["status", "retry_count", "error_log"], as_dict=True)
		self.assertEqual(row["status"], "STAGE2_RETRY_WAIT")
		self.assertEqual(int(row["retry_count"]), 1)
		self.assertIn("UNEXPECTED_RETRYABLE", row["error_log"])
		self.assertIn("RuntimeError", row["error_log"])
		self.assertIn("trace:", row["error_log"])
		self.assertNotIn("SECRET_VALUE_42", row["error_log"])
		self.assertNotIn("tok_99887766", row["error_log"])

	# ------------------------------------------------------------------
	# Test 21: Transaction rollback on DLQ failure + repeated passes no double-processing
	# ------------------------------------------------------------------
	def test_21_dlq_failure_rollback_and_repeated_passes_idempotency(self) -> None:
		# Subcase A: Failure inside mark_anchor_dead_letter_in_tx rolls back Inbox + anchor + L10 atomically!
		d_rb = self._opening_doc_dict(suffix="T21_RB")
		eid_rb = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d_rb["name"], doc_dict=d_rb, stage2_priority=10, retry_count=2,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 16, 50, 0)
		w_rb = self._new_worker("T21_RB")
		b_rb = claim_next_stage2_batch(worker_id=w_rb, batch_size=1, lease_ttl_seconds=60, now=t0, branch_ids=[self.branch_1])
		self.assertIsNotNone(b_rb)
		try:
			with patch(
				"jk_sync.sync.stage2_worker.mark_anchor_dead_letter_in_tx",
				side_effect=RuntimeError("Injected L7/L10 crash"),
			):
				with self.assertRaises(RuntimeError):
					handle_claimed_stage2_event_failure(
						eid_rb,
						frappe.QueryDeadlockError("final attempt deadlock"),
						worker_id=w_rb,
						claim_token=b_rb.claim_token,
						expected_fence_version=b_rb.events[0].fence_version,
						policy=Stage2RetryPolicy(max_retries=3),
						now=t0,
					)
			frappe.db.rollback()
			row = frappe.db.get_value("Branch Sync Inbox", eid_rb, ["status", "retry_count", "fence_version"], as_dict=True)
			self.assertEqual(row["status"], "STAGE2_PROCESSING")
			self.assertEqual(int(row["retry_count"]), 2)
			self.assertEqual(int(row["fence_version"]), b_rb.events[0].fence_version)
			self.assertEqual(
				frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Opening Entry", d_rb["name"]),))[0][0],
				0,
			)
			self.assertEqual(
				frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` = %s", (d_rb["name"],))[0][0],
				0,
			)
		finally:
			release_stage2_worker_lease(w_rb, b_rb.claim_token)
			# Transition eid_rb out so Subcase B has a clean branch
			frappe.db.sql("UPDATE `tabBranch Sync Inbox` SET `status` = 'DEAD_LETTER' WHERE `name` = %s", (eid_rb,))
			frappe.db.commit()

		# Subcase B: Repeated worker passes NEVER process the same event twice
		d_once = self._opening_doc_dict(suffix="T21_ONCE")
		eid_once = self._enqueue_inbox(
			branch_seq_id=2, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=d_once["name"], doc_dict=d_once, stage2_priority=10,
		)
		frappe.db.commit()

		r1 = run_stage2_worker_pass(worker_id=self._new_worker("T21_P1"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=5))
		r2 = run_stage2_worker_pass(worker_id=self._new_worker("T21_P2"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=6))
		self.assertEqual(r1.completed_count, 1)
		self.assertEqual(r2.claimed_count, 0)
		self.assertEqual(frappe.db.count("POS Opening Entry", {"name": d_once["name"]}), 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_once, "status"), "PROCESSED")

	# ------------------------------------------------------------------
	# Test 22: Real concurrent worker passes cannot double-claim or corrupt events
	# ------------------------------------------------------------------
	def test_22_real_concurrent_worker_passes_safe_under_mariadb_concurrency(self) -> None:
		docs = [self._opening_doc_dict(suffix=f"T22_{i}") for i in range(1, 7)]
		eids = [
			self._enqueue_inbox(
				branch_seq_id=i, event_type="POS Opening", source_doctype="POS Opening Entry",
				source_docname=d["name"], doc_dict=d, stage2_priority=10,
			)
			for i, d in enumerate(docs, start=1)
		]
		frappe.db.commit()

		sites_path = os.path.abspath(frappe.local.sites_path)
		site_name = frappe.local.site
		w_ids = [self._new_worker("T22_C0"), self._new_worker("T22_C1")]
		barrier = threading.Barrier(2)
		pass_results: list = [None, None]
		errors: list[Exception] = []

		def _worker_thread(idx: int) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				frappe.set_user("Administrator")
				barrier.wait(timeout=15)
				# Each worker runs up to 2 bounded passes of batch_size=3 to drain all 6 events
				thread_completed: list[str] = []
				for _ in range(3):
					res = run_stage2_worker_pass(
						worker_id=w_ids[idx],
						batch_size=3,
						branch_ids=[self.branch_1],
						allow_overflow=True,
					)
					thread_completed.extend(r.event_id for r in res.events if r.outcome == "COMPLETED")
					if res.claimed_count == 0:
						break
				pass_results[idx] = thread_completed
			except Exception as exc:
				errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		threads = [threading.Thread(target=_worker_thread, args=(i,)) for i in range(2)]
		for th in threads:
			th.start()
		for th in threads:
			th.join(timeout=60)

		self.assertEqual(errors, [], f"Concurrent workers raised errors: {errors}")

		set0 = set(pass_results[0])
		set1 = set(pass_results[1])
		# Strictly disjoint ownership — ZERO duplicate processing!
		self.assertEqual(set0 & set1, set())
		self.assertEqual(len(pass_results[0]) + len(pass_results[1]), 6)
		self.assertEqual(set0 | set1, set(eids))

		frappe.db.rollback()
		for d, eid in zip(docs, eids):
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "PROCESSED")
			self.assertEqual(frappe.db.get_value("POS Opening Entry", d["name"], "docstatus"), 1)
			self.assertEqual(frappe.db.count("POS Opening Entry", {"name": d["name"]}), 1)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` = %s", (self.branch_1,))[0][0],
			0,
		)
