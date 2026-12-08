"""Real-MariaDB verification tests for Phase 2.2 Corrections A, B, and C on `development.localhost`.

Covers:
- Correction A: Fresh commit-time (and phase-boundary) fencing timestamp via `clock` in
  `process_claimed_stage2_event()` preventing stale commits when a lease expires mid-processing.
- Correction B: Atomic `L3 -> L7 -> L10` anchor poisoning and DLQ propagation when
  `recover_expired_stage2_inbox_leases()` transitions expired events to `DEAD_LETTER`.
- Correction C: Atomic clearing of stale `next_retry_at` and `failed_stage` on successful
  Stage 2 completion (`STAGE2_DONE` and `PROCESSED`).
"""

from __future__ import annotations

import json
import os
import threading
import uuid
from datetime import datetime, timedelta
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

from jk_sync.db.schema import EPOCH_TIMESTAMP
from jk_sync.db.tx import FencingLostError
from jk_sync.sync.dependencies import (
	make_anchor_doc_key,
	mark_anchor_dead_letter_in_tx as real_mark_anchor_dead_letter_in_tx,
	process_dlq_propagation_batch,
)
from jk_sync.sync.stage2 import (
	claim_next_stage2_batch,
	make_stage2_worker_id,
	recover_expired_stage2_inbox_leases,
	release_stage2_worker_lease,
)
from jk_sync.sync.stage2_processor import (
	_execute_doctype_handler_in_tx as real_execute_doctype_handler_in_tx,
	process_claimed_stage2_event,
)

COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
POS_PROFILE_A = "Kabul Cash Register"
WAREHOUSE_A = "Kabul Center - JK"


class TestPhase22CorrectionsABC(FrappeTestCase):
	"""Real-MariaDB tests for Phase 2.2 Corrections A, B, and C."""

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

		self.branch_1 = self._register_branch("B1")
		self.cashier_1 = self._create_cashier("c1", self.branch_1)
		self.item_a = self._create_item(f"_Test_CABC_Item_{self._run_tag}")
		frappe.db.commit()

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		else:
			frappe.db.rollback()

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
	# Fixture helpers
	# ------------------------------------------------------------------
	def _register_branch(self, label: str) -> str:
		br = f"CABC_{self._run_tag}_{label}"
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
		email = f"cabc_{label}_{self._run_tag.lower()}@example.com"
		self._users.append(email)
		if not frappe.db.exists("User", email):
			frappe.get_doc(
				{
					"doctype": "User",
					"email": email,
					"first_name": "CABC",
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
		wid = make_stage2_worker_id(f"CABC-{self._run_tag}-{label}")
		self._worker_ids.append(wid)
		return wid

	def _opening_doc_dict(self, *, suffix: str = "1") -> dict:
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

	def _invoice_doc_dict(self, *, opening_name: str, suffix: str = "1") -> dict:
		name = f"{self.branch_1}-PSINV-{self._run_tag}-{suffix}"
		self._pos_invoices.append(name)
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
			"items": [{"item_code": self.item_a, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A}],
			"payments": [{"mode_of_payment": "Cash", "amount": 100.0}],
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
		error_log: str | None = None,
		unmet_stage2_deps: int = 0,
		event_id: str | None = None,
	) -> str:
		eid = event_id or f"CABC-{self._run_tag}-{uuid.uuid4().hex[:10]}"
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
				`fence_version`, `retry_count`, `next_retry_at`, `failed_stage`, `error_log`,
				`warehouses_verified`, `migrated_v2`, `awaiting_legacy_payload`, `legacy_hash_missing`,
				`payload`
			)
			VALUES (
				%s, %s, %s, 'Administrator', 'Administrator', 0, 0,
				%s, %s, %s, %s, %s,
				%s, %s, %s, %s,
				%s, %s, 0,
				0, %s, %s, %s, %s,
				0, 1, 0, 0,
				%s
			)
			""",
			(
				eid,
				now,
				now,
				eid,
				self.branch_1,
				branch_seq_id,
				event_type,
				status,
				f"hash-{eid}",
				source_doctype,
				source_docname,
				self.cashier_1,
				stage2_priority,
				unmet_stage2_deps,
				retry_count,
				next_retry_at,
				failed_stage,
				error_log,
				payload_str,
			),
		)
		return eid

	# ------------------------------------------------------------------
	# Correction A Tests
	# ------------------------------------------------------------------
	def test_01_correction_a_clock_advancing_past_lease_during_processing_fails_and_rolls_back(self) -> None:
		open_dict = self._opening_doc_dict(suffix="A1")
		eid = self._enqueue_inbox(
			branch_seq_id=1,
			event_type="POS Opening",
			source_doctype="POS Opening Entry",
			source_docname=open_dict["name"],
			doc_dict=open_dict,
			stage2_priority=10,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 10, 0, 0)
		worker = self._new_worker("CA1")
		batch = claim_next_stage2_batch(
			worker_id=worker,
			batch_size=1,
			lease_ttl_seconds=10,  # lease_expires_at = t0 + 10s
			now=t0,
			branch_ids=[self.branch_1],
		)
		self.assertIsNotNone(batch)
		ev = batch.events[0]

		# Deterministic injected clock: valid at function entry (t0 + 1s), then advances PAST
		# lease_expires_at (t0 + 15s) right as ERPNext document processing finishes!
		current_time = [t0 + timedelta(seconds=1)]

		def _clock() -> datetime:
			return current_time[0]

		def _slow_handler(parsed):
			out = real_execute_doctype_handler_in_tx(parsed)
			# Simulate lengthy ERPNext execution that outlived lease_ttl!
			current_time[0] = t0 + timedelta(seconds=15)
			return out

		try:
			with patch(
				"jk_sync.sync.stage2_processor._execute_doctype_handler_in_tx",
				side_effect=_slow_handler,
			):
				with self.assertRaises(FencingLostError):
					process_claimed_stage2_event(
						eid,
						worker_id=worker,
						claim_token=batch.claim_token,
						expected_fence_version=ev.fence_version,
						clock=_clock,
					)
		finally:
			release_stage2_worker_lease(worker, batch.claim_token)

		frappe.db.rollback()
		# ERPNext document MUST have been rolled back!
		self.assertFalse(frappe.db.exists("POS Opening Entry", open_dict["name"]))
		# Anchor MUST NOT be created or satisfied!
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
				(make_anchor_doc_key("POS Opening Entry", open_dict["name"]),),
			)[0][0],
			0,
		)
		# Inbox row remains STAGE2_PROCESSING at original fence_version (NOT accepted as PROCESSED!)
		row = frappe.db.get_value(
			"Branch Sync Inbox",
			eid,
			["status", "fence_version", "remote_docname"],
			as_dict=True,
		)
		self.assertEqual(row["status"], "STAGE2_PROCESSING")
		self.assertEqual(int(row["fence_version"]), ev.fence_version)
		self.assertIsNone(row["remote_docname"])

	def test_02_correction_a_valid_unexpired_lease_completes_successfully(self) -> None:
		open_dict = self._opening_doc_dict(suffix="A2")
		eid = self._enqueue_inbox(
			branch_seq_id=1,
			event_type="POS Opening",
			source_doctype="POS Opening Entry",
			source_docname=open_dict["name"],
			doc_dict=open_dict,
			stage2_priority=10,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 10, 5, 0)
		worker = self._new_worker("CA2")
		batch = claim_next_stage2_batch(
			worker_id=worker,
			batch_size=1,
			lease_ttl_seconds=10,
			now=t0,
			branch_ids=[self.branch_1],
		)
		self.assertIsNotNone(batch)
		ev = batch.events[0]

		# Clock advances from t0 + 1s to t0 + 6s (< lease_expires_at = t0 + 10s)
		current_time = [t0 + timedelta(seconds=1)]

		def _clock() -> datetime:
			return current_time[0]

		def _handler_advancing_within_lease(parsed):
			out = real_execute_doctype_handler_in_tx(parsed)
			current_time[0] = t0 + timedelta(seconds=6)
			return out

		try:
			with patch(
				"jk_sync.sync.stage2_processor._execute_doctype_handler_in_tx",
				side_effect=_handler_advancing_within_lease,
			):
				res = process_claimed_stage2_event(
					eid,
					worker_id=worker,
					claim_token=batch.claim_token,
					expected_fence_version=ev.fence_version,
					clock=_clock,
				)
		finally:
			release_stage2_worker_lease(worker, batch.claim_token)

		self.assertEqual(res.outcome, "COMPLETED")
		self.assertEqual(res.new_inbox_status, "PROCESSED")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", open_dict["name"], "docstatus"), 1)
		anchor = frappe.db.sql(
			"SELECT `stage2_done`, `processed` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
			(make_anchor_doc_key("POS Opening Entry", open_dict["name"]),),
			as_dict=True,
		)[0]
		self.assertEqual((int(anchor["stage2_done"]), int(anchor["processed"])), (1, 1))

	def test_03_correction_a_defer_boundary_also_checks_fresh_clock(self) -> None:
		missing_opening = f"{self.branch_1}-MISSING-OPE-{self._run_tag}"
		inv_dict = self._invoice_doc_dict(opening_name=missing_opening, suffix="A3")
		eid = self._enqueue_inbox(
			branch_seq_id=1,
			event_type="POS Invoice",
			source_doctype="POS Invoice",
			source_docname=inv_dict["name"],
			doc_dict=inv_dict,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 10, 10, 0)
		worker = self._new_worker("CA3")
		batch = claim_next_stage2_batch(
			worker_id=worker,
			batch_size=1,
			lease_ttl_seconds=10,
			now=t0,
			branch_ids=[self.branch_1],
		)
		self.assertIsNotNone(batch)
		ev = batch.events[0]

		# Valid at entry (t0 + 1s), then expires before Boundary 4 deferral (t0 + 15s)
		current_time = [t0 + timedelta(seconds=1)]

		def _clock() -> datetime:
			return current_time[0]

		def _slow_missing_dep(parsed):
			current_time[0] = t0 + timedelta(seconds=15)
			return real_execute_doctype_handler_in_tx(parsed)

		try:
			with patch(
				"jk_sync.sync.stage2_processor._execute_doctype_handler_in_tx",
				side_effect=_slow_missing_dep,
			):
				with self.assertRaises(FencingLostError):
					process_claimed_stage2_event(
						eid,
						worker_id=worker,
						claim_token=batch.claim_token,
						expected_fence_version=ev.fence_version,
						clock=_clock,
					)
		finally:
			release_stage2_worker_lease(worker, batch.claim_token)

		# Must NOT have deferred back to RECEIVED using an expired lease
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "STAGE2_PROCESSING")

	# ------------------------------------------------------------------
	# Correction B Tests
	# ------------------------------------------------------------------
	def test_04_correction_b_expired_below_max_retries_recovers_without_poisoning_anchor(self) -> None:
		open_dict = self._opening_doc_dict(suffix="B1")
		eid = self._enqueue_inbox(
			branch_seq_id=1,
			event_type="POS Opening",
			source_doctype="POS Opening Entry",
			source_docname=open_dict["name"],
			doc_dict=open_dict,
			retry_count=0,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 11, 0, 0)
		worker = self._new_worker("CB1")
		batch = claim_next_stage2_batch(
			worker_id=worker,
			batch_size=1,
			lease_ttl_seconds=10,
			now=t0,
			branch_ids=[self.branch_1],
		)
		self.assertIsNotNone(batch)
		release_stage2_worker_lease(worker, batch.claim_token)

		t_exp = t0 + timedelta(seconds=20)
		rec = recover_expired_stage2_inbox_leases(now=t_exp, max_retries=5, branch_ids=[self.branch_1])
		self.assertEqual(len(rec), 1)
		self.assertEqual(rec[0]["event_id"], eid)
		self.assertEqual(rec[0]["new_status"], "STAGE2_RETRY_WAIT")
		self.assertEqual(rec[0]["retry_count"], 1)
		self.assertFalse(rec[0]["dlq_propagation_enqueued"])

		# Anchor MUST NOT be poisoned and zero L10 tasks created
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

	def test_05_correction_b_expired_reaching_max_retries_poisons_anchor_and_propagates_l10(self) -> None:
		open_dict = self._opening_doc_dict(suffix="B2")
		inv_dict = self._invoice_doc_dict(opening_name=open_dict["name"], suffix="B2")

		eid_root = self._enqueue_inbox(
			branch_seq_id=1,
			event_type="POS Opening",
			source_doctype="POS Opening Entry",
			source_docname=open_dict["name"],
			doc_dict=open_dict,
			stage2_priority=10,
			retry_count=4,  # Next recovery hits max_retries=5 -> DEAD_LETTER
		)
		eid_child = self._enqueue_inbox(
			branch_seq_id=2,
			event_type="POS Invoice",
			source_doctype="POS Invoice",
			source_docname=inv_dict["name"],
			doc_dict=inv_dict,
			stage2_priority=20,
			unmet_stage2_deps=1,
		)
		now_ts = frappe.utils.now_datetime()
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `created_at`
			)
			VALUES (%s, %s, 'POS Opening Entry', %s, 'STAGE2', 'STAGE2', 0, %s)
			""",
			(eid_child, self.branch_1, open_dict["name"], now_ts),
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 11, 5, 0)
		worker = self._new_worker("CB2")
		batch = claim_next_stage2_batch(
			worker_id=worker,
			batch_size=5,
			lease_ttl_seconds=10,
			now=t0,
			branch_ids=[self.branch_1],
		)
		self.assertIsNotNone(batch)
		self.assertEqual([e.event_id for e in batch.events], [eid_root])
		release_stage2_worker_lease(worker, batch.claim_token)

		t_exp = t0 + timedelta(seconds=20)
		rec = recover_expired_stage2_inbox_leases(now=t_exp, max_retries=5, branch_ids=[self.branch_1])
		self.assertEqual(len(rec), 1)
		self.assertEqual(rec[0]["new_status"], "DEAD_LETTER")
		self.assertEqual(rec[0]["retry_count"], 5)
		self.assertTrue(rec[0]["dlq_propagation_enqueued"])

		# Inbox row is DEAD_LETTER
		row = frappe.db.get_value(
			"Branch Sync Inbox",
			eid_root,
			["status", "retry_count", "next_retry_at", "failed_stage", "locked_by", "claim_token"],
			as_dict=True,
		)
		self.assertEqual(row["status"], "DEAD_LETTER")
		self.assertEqual(int(row["retry_count"]), 5)
		self.assertIsNone(row["next_retry_at"])
		self.assertEqual(row["failed_stage"], "STAGE2")
		self.assertIsNone(row["locked_by"])
		self.assertIsNone(row["claim_token"])

		# L7 anchor is marked dead-lettered
		anchor = frappe.db.sql(
			"SELECT `own_dead_letter_event_id`, `blocked_by_upstream` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
			(make_anchor_doc_key("POS Opening Entry", open_dict["name"]),),
			as_dict=True,
		)[0]
		self.assertEqual(anchor["own_dead_letter_event_id"], eid_root)
		self.assertEqual(int(anchor["blocked_by_upstream"]), 1)

		# L10 propagation task exists and running process_dlq_propagation_batch() blocks child!
		l10_rows = frappe.db.sql(
			"""
			SELECT `action`, `root_doctype`, `root_docname`, `status`
			FROM `jk_sync_dlq_propagation`
			WHERE `root_doctype` = 'POS Opening Entry' AND `root_docname` = %s
			""",
			(open_dict["name"],),
			as_dict=True,
		)
		self.assertEqual(len(l10_rows), 1)
		self.assertEqual((l10_rows[0]["action"], l10_rows[0]["status"]), ("BLOCK", "PENDING"))

		prop_res = process_dlq_propagation_batch(worker_id=self._new_worker("CB2_PROP"), now=t_exp)
		self.assertTrue(prop_res.acquired_runner_lock)
		self.assertIn(eid_child, prop_res.transitioned_events)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_child, "status"), "BLOCKED_BY_DEPENDENCY")

	def test_06_correction_b_multiple_terminal_events_lock_l3_first_then_sorted_l7(self) -> None:
		# Intentionally create events in reverse (source_doctype, source_docname) order
		doc_z = self._opening_doc_dict(suffix="ZZZ")
		doc_b = self._invoice_doc_dict(opening_name=doc_z["name"], suffix="BBB")
		doc_a = self._invoice_doc_dict(opening_name=doc_z["name"], suffix="AAA")

		eid_z = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=doc_z["name"], doc_dict=doc_z, stage2_priority=10, retry_count=4,
		)
		eid_b = self._enqueue_inbox(
			branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice",
			source_docname=doc_b["name"], doc_dict=doc_b, stage2_priority=20, retry_count=4,
		)
		eid_a = self._enqueue_inbox(
			branch_seq_id=3, event_type="POS Invoice", source_doctype="POS Invoice",
			source_docname=doc_a["name"], doc_dict=doc_a, stage2_priority=20, retry_count=4,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 11, 10, 0)
		worker = self._new_worker("CB3")
		batch = claim_next_stage2_batch(
			worker_id=worker, batch_size=5, lease_ttl_seconds=10, now=t0, branch_ids=[self.branch_1]
		)
		self.assertIsNotNone(batch)
		self.assertEqual(len(batch.events), 3)
		release_stage2_worker_lease(worker, batch.claim_token)

		observed_calls: list[tuple[str, str, str]] = []
		l3_all_done_at_first_l7 = []

		def _spy_mark_anchor(doctype, docname, *, dead_letter_event_id, now=None):
			if not observed_calls:
				# Verify ALL 3 L3 Inbox rows were already transitioned before the first L7 call!
				statuses = {
					r[0]: r[1]
					for r in frappe.db.sql(
						"SELECT `name`, `status` FROM `tabBranch Sync Inbox` WHERE `name` IN %s",
						((eid_z, eid_b, eid_a),),
					)
				}
				l3_all_done_at_first_l7.append(all(s == "DEAD_LETTER" for s in statuses.values()))
			observed_calls.append((doctype, docname, dead_letter_event_id))
			return real_mark_anchor_dead_letter_in_tx(
				doctype, docname, dead_letter_event_id=dead_letter_event_id, now=now
			)

		t_exp = t0 + timedelta(seconds=20)
		with patch("jk_sync.sync.dependencies.mark_anchor_dead_letter_in_tx", side_effect=_spy_mark_anchor):
			rec = recover_expired_stage2_inbox_leases(now=t_exp, max_retries=5, branch_ids=[self.branch_1])

		self.assertEqual(len(rec), 3)
		self.assertEqual(l3_all_done_at_first_l7, [True])
		self.assertEqual(
			observed_calls,
			[
				("POS Invoice", doc_a["name"], eid_a),
				("POS Invoice", doc_b["name"], eid_b),
				("POS Opening Entry", doc_z["name"], eid_z),
			],
		)
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` IN %s AND `status` = 'PENDING'",
				((doc_a["name"], doc_b["name"], doc_z["name"]),),
			)[0][0],
			3,
		)

	def test_07_correction_b_tx_failure_rolls_back_inbox_anchor_and_propagation_atomically(self) -> None:
		doc_1 = self._opening_doc_dict(suffix="RB1")
		doc_2 = self._invoice_doc_dict(opening_name=doc_1["name"], suffix="RB2")

		eid_1 = self._enqueue_inbox(
			branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry",
			source_docname=doc_1["name"], doc_dict=doc_1, stage2_priority=10, retry_count=4,
		)
		eid_2 = self._enqueue_inbox(
			branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice",
			source_docname=doc_2["name"], doc_dict=doc_2, stage2_priority=20, retry_count=4,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 11, 15, 0)
		worker = self._new_worker("CB4")
		batch = claim_next_stage2_batch(
			worker_id=worker, batch_size=5, lease_ttl_seconds=10, now=t0, branch_ids=[self.branch_1]
		)
		self.assertIsNotNone(batch)
		orig_fences = {e.event_id: e.fence_version for e in batch.events}
		release_stage2_worker_lease(worker, batch.claim_token)

		call_count = [0]

		def _fail_on_second_anchor(doctype, docname, *, dead_letter_event_id, now=None):
			call_count[0] += 1
			if call_count[0] == 2:
				raise RuntimeError("Injected mid-recovery L7/L10 failure")
			return real_mark_anchor_dead_letter_in_tx(
				doctype, docname, dead_letter_event_id=dead_letter_event_id, now=now
			)

		t_exp = t0 + timedelta(seconds=20)
		with patch("jk_sync.sync.dependencies.mark_anchor_dead_letter_in_tx", side_effect=_fail_on_second_anchor):
			with self.assertRaises(RuntimeError):
				recover_expired_stage2_inbox_leases(now=t_exp, max_retries=5, branch_ids=[self.branch_1])

		frappe.db.rollback()
		# BOTH Inbox rows rolled back completely
		for eid in (eid_1, eid_2):
			row = frappe.db.get_value("Branch Sync Inbox", eid, ["status", "fence_version", "retry_count"], as_dict=True)
			self.assertEqual(row["status"], "STAGE2_PROCESSING")
			self.assertEqual(int(row["fence_version"]), orig_fences[eid])
			self.assertEqual(int(row["retry_count"]), 4)
		# ZERO anchors & ZERO L10 tasks committed
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` IN %s",
				((make_anchor_doc_key("POS Opening Entry", doc_1["name"]), make_anchor_doc_key("POS Invoice", doc_2["name"])),),
			)[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` IN %s",
				((doc_1["name"], doc_2["name"]),),
			)[0][0],
			0,
		)

	def test_08_correction_b_concurrent_recovery_workers_no_duplicate_terminal_or_propagation(self) -> None:
		docs = [self._opening_doc_dict(suffix=f"CONC{i}") for i in range(1, 5)]
		eids = [
			self._enqueue_inbox(
				branch_seq_id=i, event_type="POS Opening", source_doctype="POS Opening Entry",
				source_docname=d["name"], doc_dict=d, stage2_priority=10, retry_count=4,
			)
			for i, d in enumerate(docs, start=1)
		]
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 11, 20, 0)
		worker = self._new_worker("CB5")
		batch = claim_next_stage2_batch(
			worker_id=worker, batch_size=10, lease_ttl_seconds=10, now=t0, branch_ids=[self.branch_1]
		)
		self.assertIsNotNone(batch)
		self.assertEqual(len(batch.events), 4)
		release_stage2_worker_lease(worker, batch.claim_token)

		t_exp = t0 + timedelta(seconds=20)
		sites_path = os.path.abspath(frappe.local.sites_path)
		site_name = frappe.local.site
		barrier = threading.Barrier(2)
		results: list[list[dict]] = [[], []]
		errors: list[Exception] = []

		def _runner(idx: int) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				frappe.set_user("Administrator")
				barrier.wait(timeout=10)
				results[idx] = recover_expired_stage2_inbox_leases(
					now=t_exp, max_retries=5, branch_ids=[self.branch_1]
				)
			except Exception as exc:
				errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		threads = [threading.Thread(target=_runner, args=(i,)) for i in range(2)]
		for th in threads:
			th.start()
		for th in threads:
			th.join(timeout=30)

		self.assertEqual(errors, [], f"Concurrent recovery raised errors: {errors}")

		recovered_ids_0 = [r["event_id"] for r in results[0]]
		recovered_ids_1 = [r["event_id"] for r in results[1]]
		# Disjoint sets whose union is all 4 events — zero duplicate transitions!
		self.assertEqual(set(recovered_ids_0) & set(recovered_ids_1), set())
		self.assertEqual(set(recovered_ids_0) | set(recovered_ids_1), set(eids))

		frappe.db.rollback()
		for d, eid in zip(docs, eids):
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "DEAD_LETTER")
			self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid, "fence_version")), 2)
			l10_cnt = frappe.db.sql(
				"""
				SELECT COUNT(*) FROM `jk_sync_dlq_propagation`
				WHERE `root_doctype` = 'POS Opening Entry' AND `root_docname` = %s AND `status` = 'PENDING'
				""",
				(d["name"],),
			)[0][0]
			self.assertEqual(l10_cnt, 1)

	# ------------------------------------------------------------------
	# Correction C Tests
	# ------------------------------------------------------------------
	def test_09_correction_c_clears_stale_retry_metadata_atomically_on_success(self) -> None:
		t0 = datetime(2026, 12, 3, 12, 0, 0)
		open_dict = self._opening_doc_dict(suffix="C1")
		inv_dict = self._invoice_doc_dict(opening_name=open_dict["name"], suffix="C1")

		# Seed BOTH events in STAGE2_RETRY_WAIT with stale retry metadata
		eid_open = self._enqueue_inbox(
			branch_seq_id=1,
			event_type="POS Opening",
			source_doctype="POS Opening Entry",
			source_docname=open_dict["name"],
			doc_dict=open_dict,
			status="STAGE2_RETRY_WAIT",
			stage2_priority=10,
			retry_count=2,
			next_retry_at=t0,
			failed_stage="STAGE2",
			error_log="Prior transient failure on opening",
		)
		eid_inv = self._enqueue_inbox(
			branch_seq_id=2,
			event_type="POS Invoice",
			source_doctype="POS Invoice",
			source_docname=inv_dict["name"],
			doc_dict=inv_dict,
			status="STAGE2_RETRY_WAIT",
			stage2_priority=20,
			retry_count=3,
			next_retry_at=t0,
			failed_stage="STAGE2",
			error_log="Prior transient failure on invoice",
		)
		frappe.db.commit()

		# Reclaim at t0 + 5s and process POS Opening -> PROCESSED
		t1 = t0 + timedelta(seconds=5)
		w1 = self._new_worker("CC1")
		b1 = claim_next_stage2_batch(worker_id=w1, batch_size=1, lease_ttl_seconds=60, now=t1, branch_ids=[self.branch_1])
		self.assertIsNotNone(b1)
		self.assertEqual(b1.events[0].event_id, eid_open)
		try:
			res_open = process_claimed_stage2_event(
				eid_open,
				worker_id=w1,
				claim_token=b1.claim_token,
				expected_fence_version=b1.events[0].fence_version,
				now=t1,
			)
		finally:
			release_stage2_worker_lease(w1, b1.claim_token)

		self.assertEqual(res_open.outcome, "COMPLETED")
		self.assertEqual(res_open.new_inbox_status, "PROCESSED")
		open_row = frappe.db.get_value(
			"Branch Sync Inbox",
			eid_open,
			["status", "retry_count", "next_retry_at", "failed_stage"],
			as_dict=True,
		)
		self.assertEqual(open_row["status"], "PROCESSED")
		self.assertEqual(int(open_row["retry_count"]), 2)
		self.assertIsNone(open_row["next_retry_at"])
		self.assertIsNone(open_row["failed_stage"])

		# Reclaim POS Invoice -> STAGE2_DONE; first verify rollback atomicity if anchor step fails!
		w2 = self._new_worker("CC2")
		b2 = claim_next_stage2_batch(worker_id=w2, batch_size=1, lease_ttl_seconds=60, now=t1, branch_ids=[self.branch_1])
		self.assertIsNotNone(b2)
		self.assertEqual(b2.events[0].event_id, eid_inv)

		try:
			with patch("jk_sync.sync.dependencies.satisfy_anchor_in_tx", side_effect=RuntimeError("boom")):
				with self.assertRaises(RuntimeError):
					process_claimed_stage2_event(
						eid_inv,
						worker_id=w2,
						claim_token=b2.claim_token,
						expected_fence_version=b2.events[0].fence_version,
						now=t1,
					)
			frappe.db.rollback()
			# Rollback preserved stale metadata (proving clearing is NOT in a separate transaction!)
			mid_row = frappe.db.get_value(
				"Branch Sync Inbox",
				eid_inv,
				["status", "next_retry_at", "failed_stage"],
				as_dict=True,
			)
			self.assertEqual(mid_row["status"], "STAGE2_PROCESSING")
			self.assertEqual(mid_row["next_retry_at"], t0)
			self.assertEqual(mid_row["failed_stage"], "STAGE2")

			# Now complete normally -> STAGE2_DONE with next_retry_at & failed_stage atomically cleared!
			res_inv = process_claimed_stage2_event(
				eid_inv,
				worker_id=w2,
				claim_token=b2.claim_token,
				expected_fence_version=b2.events[0].fence_version,
				now=t1,
			)
		finally:
			release_stage2_worker_lease(w2, b2.claim_token)

		self.assertEqual(res_inv.outcome, "COMPLETED")
		self.assertEqual(res_inv.new_inbox_status, "STAGE2_DONE")
		inv_row = frappe.db.get_value(
			"Branch Sync Inbox",
			eid_inv,
			["status", "retry_count", "next_retry_at", "failed_stage", "stage3_group_key", "warehouses_verified"],
			as_dict=True,
		)
		self.assertEqual(inv_row["status"], "STAGE2_DONE")
		self.assertEqual(int(inv_row["retry_count"]), 3)
		self.assertIsNone(inv_row["next_retry_at"])
		self.assertIsNone(inv_row["failed_stage"])
		self.assertEqual(inv_row["stage3_group_key"], f"S3::WH::{WAREHOUSE_A}")
		self.assertEqual(int(inv_row["warehouses_verified"]), 1)
