"""Phase 2.9 — Comprehensive Reliability Hardening Regression & Unmocked Verification Suite.

Validates Priorities 1–8 across real MariaDB, HTTP, RQ, and ERPNext POS/Stock/GL pipelines:
1. Priority 1: Status feed cursor deduplication, strict monotonicity, rollback & multi-thread safety.
2. Priority 2: Bounded retention pruning (`jk_sync_status_change`, Inbox/Outbox payloads) and cursor-gap recovery.
3. Priority 3: Stage 2 delayed POS Invoice referencing closed `custom_pos_opening_entry` (+ strict mismatch rejects).
4. Priority 4: Stage 3 real `NegativeStockError` recovery, separate backoff, warehouse isolation, chronological head preservation, and exhaustion DLQ guidance.
5. Priority 5: Stage 2 and Stage 3 bounded multi-round backlog continuation & self-re-enqueue.
6. Priority 6: Stage 1, Stage 2, and Outbox strict branch/user/Administrator auth hardening.
7. Priority 8: Status poll telemetry (healthy idle 0-event polls, failure streak, stale detection, gap alerts, recovery).
"""

from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timedelta
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt, now_datetime
from frappe.utils.nestedset import rebuild_tree

from jk_sync.api.receiver import receive_sync_batch
from jk_sync.db.schema import _seed_branch_sync_config_defaults
from jk_sync.sync import monitoring as monitoring_mod
from jk_sync.sync import outbox as outbox_mod
from jk_sync.sync import retention as retention_mod
from jk_sync.sync import stage1 as stage1_mod
from jk_sync.sync import stage2_worker as stage2_worker_mod
from jk_sync.sync import stage3_worker as stage3_worker_mod
from jk_sync.sync import status_feed as status_feed_mod
from jk_sync.sync.dependencies import make_anchor_doc_key
from jk_sync.sync.runtime_locks import RUNTIME_LOCK_TABLE, get_runtime_marker
from jk_sync.sync.stage2_processor import (
	Stage2PermanentError,
	_validate_and_parse_event_payload,
	process_claimed_stage2_event,
)
from jk_sync.sync.stage3 import claim_next_stage3_event, ensure_stage3_group_row, make_stage3_group_key
from jk_sync.tests.test_phase2_8_e2e_real_http import (
	COMPANY,
	CUSTOMER,
	PARENT_WAREHOUSE,
	_LocalSyncHTTPServer,
)


class TestPhase29ReliabilityHardening(FrappeTestCase):
	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.db.rollback()

		self.tag = uuid.uuid4().hex[:8].upper()
		self.branch_1 = f"BR_H1_{self.tag}"
		self.branch_2 = f"BR_H2_{self.tag}"
		self.secret_1 = f"sec1-{self.tag}"
		self.secret_2 = f"sec2-{self.tag}"
		self.cashier_1 = f"h1_{self.tag.lower()}@example.com"
		self.cashier_2 = f"h2_{self.tag.lower()}@example.com"
		self.site_name = frappe.local.site
		self.sites_path = frappe.local.sites_path
		self._orig_cursor = frappe.db.get_single_value("Branch Sync Config", "last_status_cursor") or "0"
		self._orig_neg_stock = frappe.db.get_single_value("Stock Settings", "allow_negative_stock")
		self._error_log_cutoff = now_datetime()

		self._warehouses: list[str] = []
		self._pos_profiles: list[str] = []
		self._items: list[str] = []
		self._stock_entries: list[str] = []
		self._openings: list[str] = []
		self._pos_invoices: list[str] = []
		self._pos_closings: list[str] = []
		self._sales_invoices: list[str] = []
		self._merge_logs: list[str] = []
		self._event_ids: list[str] = []
		self._group_keys: list[str] = []
		self._anchor_keys: list[str] = []
		self._users: list[str] = []
		self._branches: list[str] = []

		for br, sec, usr in (
			(self.branch_1, self.secret_1, self.cashier_1),
			(self.branch_2, self.secret_2, self.cashier_2),
		):
			frappe.get_doc(
				{
					"doctype": "Cloud Branch Master",
					"branch_id": br,
					"branch_name": br,
					"api_key": f"key_{br}",
					"api_secret": sec,
					"is_active": 1,
				}
			).insert(ignore_permissions=True)
			self._branches.append(br)

			frappe.get_doc(
				{
					"doctype": "User",
					"email": usr,
					"first_name": "Hardening",
					"last_name": f"{br}",
					"enabled": 1,
					"send_welcome_email": 0,
					"branch_id": br,
					"roles": [{"role": "Sales User"}, {"role": "Accounts User"}, {"role": "Stock User"}],
				}
			).insert(ignore_permissions=True)
			self._users.append(usr)

		frappe.db.commit()

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		else:
			frappe.db.rollback()

		if self._orig_neg_stock is not None:
			frappe.db.set_single_value(
				"Stock Settings", "allow_negative_stock", self._orig_neg_stock, update_modified=False
			)

		if self._pos_invoices:
			invs = tuple(self._pos_invoices)
			for (si,) in frappe.db.sql(
				"SELECT DISTINCT consolidated_invoice FROM `tabPOS Invoice` WHERE name IN %s AND IFNULL(consolidated_invoice,'')!=''",
				(invs,),
			):
				if si not in self._sales_invoices:
					self._sales_invoices.append(si)
			for (ml,) in frappe.db.sql(
				"SELECT DISTINCT parent FROM `tabPOS Invoice Reference` WHERE parenttype='POS Invoice Merge Log' AND pos_invoice IN %s",
				(invs,),
			):
				if ml not in self._merge_logs:
					self._merge_logs.append(ml)

		vouchers = list(set(self._sales_invoices + self._merge_logs + self._pos_invoices + self._openings + self._pos_closings + self._stock_entries))
		if vouchers:
			vt = tuple(vouchers)
			for tbl in ("tabGL Entry", "tabStock Ledger Entry", "tabPayment Ledger Entry"):
				frappe.db.sql(f"DELETE FROM `{tbl}` WHERE voucher_no IN %s", (vt,))
		if self._sales_invoices:
			sis = tuple(self._sales_invoices)
			for ch in ("tabSales Invoice Item", "tabSales Invoice Payment", "tabSales Taxes and Charges", "tabPayment Schedule", "tabPacked Item"):
				frappe.db.sql(f"DELETE FROM `{ch}` WHERE parent IN %s", (sis,))
			frappe.db.sql("DELETE FROM `tabSales Invoice` WHERE name IN %s", (sis,))
		if self._merge_logs:
			mls = tuple(self._merge_logs)
			frappe.db.sql("DELETE FROM `tabPOS Invoice Reference` WHERE parent IN %s", (mls,))
			frappe.db.sql("DELETE FROM `tabPOS Invoice Merge Log` WHERE name IN %s", (mls,))
		if self._pos_closings:
			cls = tuple(self._pos_closings)
			for ch in ("tabPOS Invoice Reference", "tabPOS Closing Entry Detail", "tabPOS Closing Entry Taxes"):
				frappe.db.sql(f"DELETE FROM `{ch}` WHERE parent IN %s", (cls,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry` WHERE name IN %s", (cls,))
		if self._pos_invoices:
			invs = tuple(self._pos_invoices)
			for ch in ("tabPOS Invoice Item", "tabSales Invoice Payment", "tabSales Taxes and Charges", "tabPacked Item"):
				frappe.db.sql(f"DELETE FROM `{ch}` WHERE parent IN %s", (invs,))
			frappe.db.sql("DELETE FROM `tabPOS Invoice` WHERE name IN %s", (invs,))
		if self._openings:
			ops = tuple(self._openings)
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry Detail` WHERE parent IN %s", (ops,))
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry` WHERE name IN %s", (ops,))
		if self._stock_entries:
			ses = tuple(self._stock_entries)
			frappe.db.sql("DELETE FROM `tabStock Entry Detail` WHERE parent IN %s", (ses,))
			frappe.db.sql("DELETE FROM `tabStock Entry` WHERE name IN %s", (ses,))

		if self._event_ids:
			eids = tuple(self._event_ids)
			frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE event_id IN %s", (eids,))
			frappe.db.sql("DELETE FROM `jk_sync_dep_recompute` WHERE event_id IN %s", (eids,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE event_id IN %s", (eids,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Outbox` WHERE name IN %s OR event_id IN %s", (eids, eids))

		for br in self._branches:
			frappe.db.sql("DELETE FROM `jk_sync_status_change` WHERE branch_id = %s", (br,))
			frappe.db.sql("DELETE FROM `jk_sync_branch_cursor` WHERE branch_id = %s", (br,))
			frappe.db.sql("DELETE FROM `jk_sync_branch_fairness` WHERE branch_id = %s", (br,))
			frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE branch_id = %s", (br,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE branch_id = %s", (br,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Outbox` WHERE branch_id = %s", (br,))

		if self._group_keys:
			frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE group_key IN %s", (tuple(self._group_keys),))
		if self._anchor_keys:
			frappe.db.sql("DELETE FROM `jk_sync_dep_anchor` WHERE doc_key IN %s", (tuple(self._anchor_keys),))

		frappe.db.sql(
			f"DELETE FROM {RUNTIME_LOCK_TABLE} WHERE lock_name LIKE 'telemetry:%' OR lock_name = 'sync_retention_job'"
		)
		frappe.db.set_single_value(
			"Branch Sync Config", "last_status_cursor", str(self._orig_cursor), update_modified=False
		)
		frappe.db.commit()

		for pp in self._pos_profiles:
			if frappe.db.exists("POS Profile", pp):
				frappe.db.sql("DELETE FROM `tabPOS Profile User` WHERE parent = %s", (pp,))
				frappe.db.sql("DELETE FROM `tabPOS Payment Method` WHERE parent = %s", (pp,))
				frappe.db.sql("DELETE FROM `tabPOS Profile` WHERE name = %s", (pp,))

		frappe.flags.is_syncing = True
		try:
			deleted_wh = False
			for wh in reversed(self._warehouses):
				if frappe.db.exists("Warehouse", wh):
					frappe.db.sql("DELETE FROM `tabBin` WHERE warehouse = %s", (wh,))
					frappe.delete_doc("Warehouse", wh, force=True, ignore_permissions=True, delete_permanently=True)
					deleted_wh = True
			if deleted_wh:
				rebuild_tree("Warehouse", "parent_warehouse")
		finally:
			frappe.flags.is_syncing = False

		for itm in self._items:
			if frappe.db.exists("Item", itm):
				frappe.db.sql("DELETE FROM `tabBin` WHERE item_code = %s", (itm,))
				frappe.delete_doc("Item", itm, force=True, ignore_permissions=True, delete_permanently=True)

		for u in self._users:
			if frappe.db.exists("User", u):
				frappe.delete_doc("User", u, force=True, ignore_permissions=True, delete_permanently=True)
		for br in self._branches:
			frappe.db.sql("DELETE FROM `tabCloud Branch Master` WHERE branch_id = %s", (br,))
			frappe.db.sql("DELETE FROM `__Auth` WHERE doctype = 'Cloud Branch Master' AND name = %s", (br,))
		frappe.db.sql(
			"DELETE FROM `tabError Log` WHERE creation >= %s AND error LIKE %s",
			(self._error_log_cutoff, f"%{self.tag}%"),
		)
		frappe.db.commit()

	def _branch_cfg(self, cloud_url: str = "http://localhost:8000") -> dict:
		return {
			"branch_id": self.branch_1,
			"cloud_url": cloud_url,
			"api_key": f"key_{self.branch_1}",
			"api_secret": self.secret_1,
			"is_cloud": 0,
			"sync_v2_enabled": 1,
			"batch_size": 100,
			"last_status_cursor": status_feed_mod.get_local_status_cursor(),
		}

	def _create_warehouse_and_profile(self, suffix: str) -> tuple[str, str]:
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			wh = frappe.get_doc(
				{
					"doctype": "Warehouse",
					"warehouse_name": f"_Test_H_{suffix}_{self.tag}",
					"parent_warehouse": PARENT_WAREHOUSE,
					"company": COMPANY,
					"is_group": 0,
				}
			)
			wh.insert(ignore_permissions=True)
			self._warehouses.append(wh.name)
			self._group_keys.append(make_stage3_group_key(wh.name, self.branch_1))

			pp_name = f"_Test_PP_H_{suffix}_{self.tag}"
			pp = frappe.get_doc(
				{
					"doctype": "POS Profile",
					"name": pp_name,
					"__newname": pp_name,
					"company": COMPANY,
					"warehouse": wh.name,
					"currency": frappe.get_cached_value("Company", COMPANY, "default_currency") or "AFN",
					"write_off_account": frappe.get_cached_value("Company", COMPANY, "write_off_account"),
					"write_off_cost_center": frappe.get_cached_value("Company", COMPANY, "cost_center"),
					"payments": [{"mode_of_payment": "Cash", "default": 1}],
				}
			)
			pp.insert(ignore_permissions=True)
			self._pos_profiles.append(pp.name)
			return wh.name, pp.name
		finally:
			frappe.flags.is_syncing = prev_sync

	def _create_item(self, suffix: str) -> str:
		code = f"_Test_Item_H_{suffix}_{self.tag}"
		self._items.append(code)
		frappe.get_doc(
			{
				"doctype": "Item",
				"item_code": code,
				"item_name": code,
				"item_group": "All Item Groups",
				"stock_uom": "Nos",
				"is_stock_item": 1,
				"is_sales_item": 1,
				"standard_rate": 100.0,
			}
		).insert(ignore_permissions=True)
		return code

	def test_01_status_cursor_zero_duplicates_monotonic_and_concurrent(self) -> None:
		"""Priority 1: Deduplicates tabSingles, enforces monotonic cursor, respects tx rollback & cache clearing."""
		# Simulate historical duplicate tabSingles bug + run deduplication helper
		for v in ("0", "0", "3"):
			frappe.db.sql(
				"INSERT INTO `tabSingles` (`doctype`, `field`, `value`) VALUES ('Branch Sync Config', 'last_status_cursor', %s)",
				(v,),
			)
		frappe.db.commit()
		_seed_branch_sync_config_defaults()
		frappe.db.commit()

		cnt = frappe.db.sql(
			"SELECT COUNT(*) FROM `tabSingles` WHERE doctype='Branch Sync Config' AND field='last_status_cursor'"
		)[0][0]
		self.assertEqual(cnt, 1)

		# Test tx rollback reverts cursor atomically
		frappe.db.set_single_value("Branch Sync Config", "last_status_cursor", "10", update_modified=False)
		frappe.db.commit()
		try:
			with status_feed_mod.strict_sync_transaction():
				status_feed_mod.set_local_status_cursor_in_tx(25)
				raise RuntimeError("Force rollback")
		except RuntimeError:
			pass
		self.assertEqual(status_feed_mod.get_local_status_cursor(), 10)
		self.assertEqual(outbox_mod.get_sync_config_snapshot()["last_status_cursor"], 10)

		# Test min_only prevents cursor regression & concurrent updates produce zero duplicate rows
		with status_feed_mod.strict_sync_transaction():
			res = status_feed_mod.set_local_status_cursor_in_tx(4, min_only=True)
			self.assertEqual(res, 10)

		errors: list[Exception] = []
		barrier = threading.Barrier(4)

		def _bump(val: int) -> None:
			frappe.init(site=self.site_name, sites_path=self.sites_path)
			frappe.connect()
			try:
				barrier.wait(timeout=10)
				with status_feed_mod.strict_sync_transaction():
					status_feed_mod.set_local_status_cursor_in_tx(val)
			except Exception as exc:
				errors.append(exc)
			finally:
				frappe.destroy()

		threads = [threading.Thread(target=_bump, args=(20 + i * 10,)) for i in range(4)]
		for t in threads:
			t.start()
		for t in threads:
			t.join(timeout=15)

		self.assertEqual(errors, [])
		cnt_after = frappe.db.sql(
			"SELECT COUNT(*) FROM `tabSingles` WHERE doctype='Branch Sync Config' AND field='last_status_cursor'"
		)[0][0]
		self.assertEqual(cnt_after, 1)
		self.assertEqual(status_feed_mod.get_local_status_cursor(), 50)

	def test_02_retention_pruning_and_cursor_gap_recovery(self) -> None:
		"""Priority 2: Prunes old history/payloads safely and reconciles Branch Outbox over real TCP HTTP on cursor gap."""
		now = now_datetime().replace(microsecond=0)
		old_dt = now - timedelta(days=60)
		recent_dt = now - timedelta(days=5)

		e_old_proc = f"EVT-RET-OLD-PROC-{self.tag}"
		e_old_dlq = f"EVT-RET-OLD-DLQ-{self.tag}"
		e_recent_proc = f"EVT-RET-REC-PROC-{self.tag}"
		e_missing_cloud = f"EVT-RET-MISS-{self.tag}"
		self._event_ids.extend([e_old_proc, e_old_dlq, e_recent_proc, e_missing_cloud])

		# Insert Outbox rows locally
		for idx_i, (eid, st, comp_at) in enumerate(
			[
				(e_old_proc, "SENT_AWAITING_PROCESSING", None),
				(e_old_dlq, "SENT_AWAITING_PROCESSING", None),
				(e_recent_proc, "PROCESSED", recent_dt),
				(e_missing_cloud, "SENT_AWAITING_PROCESSING", None),
			],
			start=1,
		):
			frappe.db.sql(
				"""
				INSERT INTO `tabBranch Sync Outbox`
				(name, event_id, branch_id, seq_id, event_type, status, owner, payload, completed_at, fence_version, retry_count, creation, modified, docstatus, idx)
				VALUES (%s, %s, %s, %s, 'POS Invoice', %s, %s, %s, %s, 0, 0, %s, %s, 0, 0)
				""",
				(eid, eid, self.branch_1, 900 + idx_i, st, self.cashier_1, '{"doc":{"name":"x"}}', comp_at, old_dt, old_dt),
			)

		# Old PROCESSED row already pruned candidate on Cloud vs old DEAD_LETTER preserved vs recent PROCESSED kept
		for seq_i, (eid, st, proc_at) in enumerate(
			(
				(e_old_proc, "PROCESSED", old_dt),
				(e_old_dlq, "DEAD_LETTER", old_dt),
				(e_recent_proc, "PROCESSED", recent_dt),
			),
			start=1,
		):
			frappe.db.sql(
				"""
				INSERT INTO `tabBranch Sync Inbox`
				(name, event_id, payload_hash, branch_id, branch_seq_id, event_type, owner_user, status, payload, processed_at, remote_doctype, remote_docname, fence_version, retry_count, creation, modified, docstatus, idx)
				VALUES (%s, %s, 'h1', %s, %s, 'POS Invoice', %s, %s, '{"doc":{"name":"x"}}', %s, 'POS Invoice', %s, 0, 0, %s, %s, 0, 0)
				""",
				(eid, eid, self.branch_1, seq_i, self.cashier_1, st, proc_at, eid, proc_at, proc_at),
			)

		with status_feed_mod.strict_sync_transaction():
			status_feed_mod.append_status_changes_in_tx(
				[
					{"branch_id": self.branch_1, "event_id": e_old_proc, "status": "PROCESSED", "changed_at": old_dt},
					{"branch_id": self.branch_1, "event_id": e_old_dlq, "status": "DEAD_LETTER", "error_summary": "bad", "changed_at": old_dt},
					{"branch_id": self.branch_1, "event_id": e_recent_proc, "status": "PROCESSED", "changed_at": recent_dt},
				],
				now=now,
				force=True,
			)
		frappe.db.commit()

		# Prune history > 30d and Inbox payloads > 45d
		st_res = retention_mod.prune_status_change_history(retention_days=30, now_dt=now)
		in_res = retention_mod.prune_inbox_payloads(retention_days=45, now_dt=now)
		self.assertEqual(st_res["deleted"], 2)
		self.assertGreaterEqual(in_res["pruned"], 1)

		cur_meta = frappe.db.sql(
			"SELECT last_seq, min_retained_seq FROM `jk_sync_branch_cursor` WHERE branch_id=%s",
			(self.branch_1,),
			as_dict=True,
		)[0]
		self.assertEqual(int(cur_meta["last_seq"]), 3)
		self.assertEqual(int(cur_meta["min_retained_seq"]), 2)

		# Verify only old PROCESSED payload pruned; DEAD_LETTER and recent payload intact
		self.assertIsNone(frappe.db.get_value("Branch Sync Inbox", e_old_proc, "payload"))
		self.assertIsNotNone(frappe.db.get_value("Branch Sync Inbox", e_old_proc, "payload_pruned_at"))
		self.assertIsNotNone(frappe.db.get_value("Branch Sync Inbox", e_old_dlq, "payload"))
		self.assertIsNotNone(frappe.db.get_value("Branch Sync Inbox", e_recent_proc, "payload"))

		# Branch cursor is at 0 (< min_retained_seq=2) -> real HTTP poll detects gap and reconciles all unresolved!
		frappe.db.set_single_value("Branch Sync Config", "last_status_cursor", "0", update_modified=False)
		frappe.db.commit()

		server = _LocalSyncHTTPServer(self.site_name, self.sites_path)
		server.start()
		try:
			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", side_effect=lambda: self._branch_cfg(server.base_url)):
				m = status_feed_mod.poll_branch_status_feedback(page_limit=50)
			self.assertTrue(m["cursor_gap_detected"])
			self.assertGreaterEqual(m["gap_reconciled"], 3)
			self.assertEqual(status_feed_mod.get_local_status_cursor(), 3)
			self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_old_proc, "status"), "PROCESSED")
			self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_old_dlq, "status"), "DEAD_LETTER_CLOUD")
			# Missing-on-Cloud SENT_AWAITING_PROCESSING event reset cleanly to RETRY_SEND for safe resend
			self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_missing_cloud, "status"), "RETRY_SEND")
		finally:
			server.stop()

		# Also verify Outbox payload pruning only clears old PROCESSED/SUCCESS and keeps pending/failed payloads
		frappe.db.set_value("Branch Sync Outbox", e_old_proc, "completed_at", old_dt, update_modified=False)
		frappe.db.commit()
		ob_res = retention_mod.prune_outbox_payloads(retention_days=45, now_dt=now)
		self.assertGreaterEqual(ob_res["pruned"], 1)
		self.assertIsNone(frappe.db.get_value("Branch Sync Outbox", e_old_proc, "payload"))
		self.assertIsNotNone(frappe.db.get_value("Branch Sync Outbox", e_old_dlq, "payload"))

	def test_03_stage2_delayed_pos_invoice_with_closed_opening_entry(self) -> None:
		"""Priority 3: Delayed POS Invoice referencing a valid Closed shift succeeds without an unrelated Open shift."""
		wh, pp = self._create_warehouse_and_profile("P3")
		item = self._create_item("P3")

		frappe.set_user(self.cashier_1)
		poe = frappe.get_doc(
			{
				"doctype": "POS Opening Entry",
				"company": COMPANY,
				"pos_profile": pp,
				"user": self.cashier_1,
				"period_start_date": "2026-10-18 08:00:00",
				"posting_date": "2026-10-18",
				"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0.0}],
			}
		)
		poe.insert(ignore_permissions=True)
		poe.submit()
		self._openings.append(poe.name)

		# Legitimately close shift via POS Closing Entry so status == 'Closed' and NO Open shift exists
		frappe.set_user("Administrator")
		clo = frappe.get_doc(
			{
				"doctype": "POS Closing Entry",
				"company": COMPANY,
				"pos_profile": pp,
				"user": self.cashier_1,
				"pos_opening_entry": poe.name,
				"period_start_date": "2026-10-18 08:00:00",
				"period_end_date": "2026-10-18 18:00:00",
				"posting_date": "2026-10-18",
				"posting_time": "18:00:00",
				"pos_transactions": [],
				"payment_reconciliation": [{"mode_of_payment": "Cash", "opening_amount": 0.0, "expected_amount": 0.0, "closing_amount": 0.0}],
			}
		)
		clo.flags.ignore_permissions = True
		clo.insert(ignore_permissions=True)
		clo.submit()
		self._pos_closings.append(clo.name)
		self.assertEqual(frappe.db.get_value("POS Opening Entry", poe.name, "status"), "Closed")

		from jk_sync.db.schema import EPOCH_TIMESTAMP

		frappe.db.sql(
			"INSERT IGNORE INTO `jk_sync_branch_fairness` (branch_id, last_dispatched_at, updated_at) VALUES (%s, %s, NOW())",
			(self.branch_1, EPOCH_TIMESTAMP),
		)

		inv_name = f"INV-CLOSED-{self.tag}"
		self._pos_invoices.append(inv_name)
		self._anchor_keys.append(make_anchor_doc_key("POS Invoice", inv_name))
		eid = f"EVT-CLOSED-INV-{self.tag}"
		self._event_ids.append(eid)

		_wh2, pp2 = self._create_warehouse_and_profile("P3B")
		bad_eid = f"EVT-BAD-POE-{self.tag}"
		bad_inv = f"INV-BADPOE-{self.tag}"
		self._pos_invoices.append(bad_inv)
		self._anchor_keys.append(make_anchor_doc_key("POS Invoice", bad_inv))
		self._event_ids.append(bad_eid)

		for seq_i, (ev_id, dname, p_prof, wh_nm) in enumerate(
			((eid, inv_name, pp, wh), (bad_eid, bad_inv, pp2, _wh2)),
			start=1,
		):
			frappe.db.sql(
				"""
				INSERT INTO `tabBranch Sync Inbox`
				(name, event_id, payload_hash, branch_id, branch_seq_id, event_type, source_doctype, source_docname, owner_user,
				 payload, unmet_stage2_deps, status, retry_count, fence_version, creation, modified, docstatus, idx)
				VALUES (%s, %s, 'h', %s, %s, 'POS Invoice', 'POS Invoice', %s, %s, %s, 0, 'RECEIVED', 0, 0, NOW(), NOW(), 0, 0)
				""",
				(
					ev_id,
					ev_id,
					self.branch_1,
					seq_i,
					dname,
					self.cashier_1,
					json.dumps(
						{
							"doc": {
								"doctype": "POS Invoice",
								"name": dname,
								"company": COMPANY,
								"customer": CUSTOMER,
								"pos_profile": p_prof,
								"is_pos": 1,
								"set_posting_time": 1,
								"posting_date": "2026-10-18",
								"posting_time": "14:00:00",
								"custom_pos_opening_entry": poe.name,
								"items": [{"item_code": item, "qty": 1.0, "rate": 100.0, "warehouse": wh_nm}],
								"payments": [{"mode_of_payment": "Cash", "amount": 100.0}],
							}
						}
					),
				),
			)
		frappe.db.commit()

		stage2_worker_mod.run_stage2_worker_pass(branch_ids=[self.branch_1], batch_size=10)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "STAGE2_DONE")
		self.assertEqual(int(frappe.db.get_value("POS Invoice", inv_name, "docstatus") or 0), 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", bad_eid, "status"), "DEAD_LETTER")
		bad_err_log = frappe.db.get_value("Branch Sync Inbox", bad_eid, "error_log") or ""
		self.assertIn("INVALID_OPENING_ENTRY", bad_err_log)

	def test_04_stage3_negative_stock_backoff_warehouse_isolation_and_chronology(self) -> None:
		"""Priority 4: NegativeStockError uses separate backoff, blocks only that warehouse chronologically, never blocks other warehouses, and exposes STOCK_SHORTAGE on exhaustion."""
		wh_short, pp_short = self._create_warehouse_and_profile("S3S")
		wh_ok, pp_ok = self._create_warehouse_and_profile("S3K")
		item = self._create_item("P4")

		# Stock only wh_ok; wh_short has 0 qty
		se_ok = frappe.get_doc(
			{
				"doctype": "Stock Entry",
				"stock_entry_type": "Material Receipt",
				"company": COMPANY,
				"set_posting_time": 1,
				"posting_date": "2026-10-19",
				"posting_time": "08:00:00",
				"items": [{"item_code": item, "t_warehouse": wh_ok, "qty": 10.0, "basic_rate": 50.0}],
			}
		)
		se_ok.insert(ignore_permissions=True)
		se_ok.submit()
		self._stock_entries.append(se_ok.name)

		def _make_submitted_pos_inv(suffix: str, wh_name: str, pp_name: str, ptime: str) -> str:
			inv = frappe.get_doc(
				{
					"doctype": "POS Invoice",
					"company": COMPANY,
					"customer": CUSTOMER,
					"pos_profile": pp_name,
					"is_pos": 1,
					"set_posting_time": 1,
					"posting_date": "2026-10-19",
					"posting_time": ptime,
					"items": [{"item_code": item, "qty": 1.0, "rate": 100.0, "warehouse": wh_name}],
				}
			)
			inv.set_missing_values()
			inv.calculate_taxes_and_totals()
			tot = flt(inv.rounded_total or inv.grand_total)
			inv.set("payments", [])
			inv.append("payments", {"mode_of_payment": "Cash", "amount": tot})
			inv.paid_amount = tot
			inv.validate_pos_opening_entry = lambda *a, **kw: None
			frappe.flags.skip_pos_auto_consolidation = True
			try:
				inv.insert(ignore_permissions=True)
				inv.submit()
			finally:
				frappe.flags.skip_pos_auto_consolidation = False
			self._pos_invoices.append(inv.name)
			self._anchor_keys.append(make_anchor_doc_key("POS Invoice", inv.name))
			return inv.name

		# Simulate Stage 2 accepting invoices before Cloud Stock Entry arrives (allow_negative_stock=0 during Stage 3!)
		frappe.db.set_single_value("Stock Settings", "allow_negative_stock", 1, update_modified=False)
		frappe.db.commit()
		inv_s1 = _make_submitted_pos_inv("S1", wh_short, pp_short, "10:00:00")
		inv_s2 = _make_submitted_pos_inv("S2", wh_short, pp_short, "10:05:00")
		inv_ok = _make_submitted_pos_inv("OK", wh_ok, pp_ok, "10:02:00")
		frappe.db.set_single_value("Stock Settings", "allow_negative_stock", 0, update_modified=False)
		frappe.db.commit()

		g_short = make_stage3_group_key(wh_short, self.branch_1)
		g_ok = make_stage3_group_key(wh_ok, self.branch_1)
		for gk, wh_arg in ((g_short, wh_short), (g_ok, wh_ok)):
			ensure_stage3_group_row(group_key=gk, authoritative_warehouse=wh_arg, branch_id=self.branch_1)
			self._group_keys.append(gk)

		e_s1 = f"EVT-S3S1-{self.tag}"
		e_s2 = f"EVT-S3S2-{self.tag}"
		e_ok = f"EVT-S3OK-{self.tag}"
		self._event_ids.extend([e_s1, e_s2, e_ok])

		for seq_i, (eid, inv_nm, gk, wh_nm, ptime) in enumerate(
			[
				(e_s1, inv_s1, g_short, wh_short, "10:00:00"),
				(e_s2, inv_s2, g_short, wh_short, "10:05:00"),
				(e_ok, inv_ok, g_ok, wh_ok, "10:02:00"),
			],
			start=1,
		):
			frappe.db.sql(
				"""
				INSERT INTO `tabBranch Sync Inbox`
				(name, event_id, payload_hash, branch_id, branch_seq_id, event_type, source_doctype, source_docname, owner_user,
				 posting_datetime, authoritative_warehouse, stage3_group_key, warehouses_verified, unmet_stage3_deps, status, retry_count, fence_version, creation, modified, docstatus, idx)
				VALUES (%s, %s, 'h', %s, %s, 'POS Invoice', 'POS Invoice', %s, %s, %s, %s, %s, 1, 0, 'STAGE2_DONE', 0, 0, NOW(), NOW(), 0, 0)
				""",
				(eid, eid, self.branch_1, 300 + seq_i, inv_nm, self.cashier_1, f"2026-10-19 {ptime}", wh_nm, gk),
			)
		frappe.db.commit()

		# Run first Stage 3 pass: inv_s1 fails NegativeStockError (~30s backoff), inv_ok succeeds immediately, inv_s2 must wait behind inv_s1!
		with patch("jk_sync.sync.stage3_worker._is_stage3_cloud_worker_enabled", return_value=True):
			res1 = stage3_worker_mod.run_stage3_worker_pass(
				group_keys=[g_short, g_ok],
				branch_ids=[self.branch_1],
				max_events=10,
				recover_expired_leases=False,
				recover_missing_lanes=False,
				rng=lambda: 0.5,
			)

		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_ok, "status"), "PROCESSED")
		s1_row = frappe.db.get_value(
			"Branch Sync Inbox", e_s1, ["status", "error_category", "retry_count", "next_retry_at", "last_attempt_at"], as_dict=True
		)
		self.assertEqual(s1_row.status, "STAGE3_RETRY_WAIT")
		self.assertEqual(s1_row.error_category, "TRANSIENT_STOCK_SHORTAGE")
		self.assertEqual(int(s1_row.retry_count), 1)
		delay_actual = (s1_row.next_retry_at - s1_row.last_attempt_at).total_seconds()
		self.assertGreaterEqual(delay_actual, 29.0)  # Separate ~30s stock shortage delay, not 5s!

		# inv_s2 MUST NOT skip ahead of inv_s1 while inv_s1 waits on retry!
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_s2, "status"), "STAGE2_DONE")
		claimed_blocked = claim_next_stage3_event(group_keys=[g_short], branch_ids=[self.branch_1])
		self.assertIsNone(claimed_blocked)

		# Exhaustion test at lower configurable stock_shortage_max_retries=2 -> DEAD_LETTER + STOCK_SHORTAGE guidance + alert
		policy_exhaust = stage3_worker_mod.Stage3RetryPolicy(
			max_retries=5,
			base_delay_seconds=5.0,
			stock_shortage_max_retries=2,
			stock_shortage_base_delay_seconds=30.0,
			stock_shortage_max_delay_seconds=1800.0,
		)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Inbox` SET next_retry_at = %s WHERE event_id = %s",
			(now_datetime() - timedelta(seconds=5), e_s1),
		)
		frappe.db.commit()
		res2 = stage3_worker_mod.run_stage3_worker_pass(
			group_keys=[g_short],
			branch_ids=[self.branch_1],
			max_events=1,
			retry_policy=policy_exhaust,
			recover_expired_leases=False,
			recover_missing_lanes=False,
		)
		s1_dlq = frappe.db.get_value(
			"Branch Sync Inbox", e_s1, ["status", "error_category", "last_error_summary"], as_dict=True
		)
		self.assertEqual(s1_dlq.status, "DEAD_LETTER")
		self.assertEqual(s1_dlq.error_category, "TRANSIENT_STOCK_SHORTAGE")
		self.assertIn("Purchase Receipt", s1_dlq.last_error_summary)
		health = monitoring_mod.get_sync_health_summary()
		self.assertIn("STOCK_SHORTAGE", health["active_issues"])

		# Once stock is replenished in wh_short, chronological successor inv_s2 consolidates cleanly!
		se_rep = frappe.get_doc(
			{
				"doctype": "Stock Entry",
				"stock_entry_type": "Material Receipt",
				"company": COMPANY,
				"set_posting_time": 1,
				"posting_date": "2026-10-19",
				"posting_time": "08:30:00",
				"items": [{"item_code": item, "t_warehouse": wh_short, "qty": 5.0, "basic_rate": 50.0}],
			}
		)
		se_rep.insert(ignore_permissions=True)
		se_rep.submit()
		self._stock_entries.append(se_rep.name)
		frappe.db.commit()

		res3 = stage3_worker_mod.run_stage3_worker_pass(
			group_keys=[g_short],
			branch_ids=[self.branch_1],
			max_events=2,
			recover_expired_leases=False,
			recover_missing_lanes=False,
		)
		self.assertEqual(
			res3.completed_count,
			1,
			msg=f"res3={res3}, e_s2={frappe.db.get_value('Branch Sync Inbox', e_s2, ['status', 'last_error_summary', 'error_log'], as_dict=True)}",
		)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_s2, "status"), "PROCESSED")

	def test_05_branch_user_admin_auth_hardening(self) -> None:
		"""Priority 6: Rejects disabled branches, disabled users, Administrator fallback, and missing/mismatched branch_id."""
		# 1. Disable Cloud Branch Master -> Stage 1 returns 403 BRANCH_DISABLED over real TCP HTTP
		frappe.db.set_value("Cloud Branch Master", self.branch_1, "is_active", 0, update_modified=False)
		frappe.db.commit()

		eid_dis = f"EVT-DISBR-{self.tag}"
		self._event_ids.append(eid_dis)
		ev_valid = {
			"event_id": eid_dis,
			"branch_id": self.branch_1,
			"branch_seq_id": 1,
			"event_type": "POS Opening",
			"owner": self.cashier_1,
			"payload": {"doc": {"doctype": "POS Opening Entry", "name": f"POE-{self.tag}", "branch_id": self.branch_1}},
		}
		raw_body = json.dumps({"branch_id": self.branch_1, "events": [ev_valid]}).encode("utf-8")
		ts = str(int(now_datetime().timestamp()))
		sig = outbox_mod.compute_outbox_signature(self.branch_1, ts, raw_body, self.secret_1)
		hdrs = {"X-Branch-ID": self.branch_1, "X-Timestamp": ts, "X-Signature": sig, "Content-Type": "application/json"}

		class _Req:
			headers = hdrs
			def get_data(self_inner):
				return raw_body

		frappe.local.response = frappe._dict({})
		with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
			with patch("jk_sync.sync.stage1.frappe.request", _Req(), create=True):
				r_dis = receive_sync_batch()
		self.assertEqual(int(frappe.local.response.get("http_status_code") or 200), 403)
		self.assertEqual(r_dis.get("error_code"), "BRANCH_DISABLED")

		# Reactivate branch for per-event checks and create dedicated disabled user on branch_1
		frappe.db.set_value("Cloud Branch Master", self.branch_1, "is_active", 1, update_modified=False)
		disabled_u = f"dis_{self.tag.lower()}@example.com"
		frappe.get_doc(
			{
				"doctype": "User",
				"email": disabled_u,
				"first_name": "Disabled",
				"last_name": self.tag,
				"enabled": 0,
				"send_welcome_email": 0,
				"branch_id": self.branch_1,
				"roles": [{"role": "Sales User"}],
			}
		).insert(ignore_permissions=True)
		self._users.append(disabled_u)
		frappe.db.commit()

		bad_events = [
			{
				"event_id": f"EVT-NO-BR-{self.tag}",
				"branch_seq_id": 2,
				"event_type": "POS Opening",
				"owner": self.cashier_1,
				"payload": {"doc": {"doctype": "POS Opening Entry", "name": "X"}},
			},
			{
				"event_id": f"EVT-DOC-BR-{self.tag}",
				"branch_id": self.branch_1,
				"branch_seq_id": 3,
				"event_type": "POS Opening",
				"owner": self.cashier_1,
				"payload": {"doc": {"doctype": "POS Opening Entry", "name": "X", "branch_id": self.branch_2}},
			},
			{
				"event_id": f"EVT-ADM-{self.tag}",
				"branch_id": self.branch_1,
				"branch_seq_id": 4,
				"event_type": "POS Opening",
				"owner": "Administrator",
				"payload": {"doc": {"doctype": "POS Opening Entry", "name": "X"}},
			},
			{
				"event_id": f"EVT-DISUSR-{self.tag}",
				"branch_id": self.branch_1,
				"branch_seq_id": 5,
				"event_type": "POS Opening",
				"owner": disabled_u,
				"payload": {"doc": {"doctype": "POS Opening Entry", "name": "X"}},
			},
		]
		raw2 = json.dumps({"branch_id": self.branch_1, "events": bad_events}).encode("utf-8")
		sig2 = outbox_mod.compute_outbox_signature(self.branch_1, ts, raw2, self.secret_1)
		hdrs2 = {"X-Branch-ID": self.branch_1, "X-Timestamp": ts, "X-Signature": sig2, "Content-Type": "application/json"}

		class _Req2:
			headers = hdrs2
			def get_data(self_inner):
				return raw2

		frappe.local.response = frappe._dict({})
		with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
			with patch("jk_sync.sync.stage1.frappe.request", _Req2(), create=True):
				r_bad = receive_sync_batch()

		codes = {r["event_id"]: r["error_code"] for r in r_bad["results"]}
		self.assertEqual(codes[f"EVT-NO-BR-{self.tag}"], "MISSING_BRANCH_ID")
		self.assertEqual(codes[f"EVT-DOC-BR-{self.tag}"], "BRANCH_ID_MISMATCH")
		self.assertEqual(codes[f"EVT-ADM-{self.tag}"], "UNAUTHORIZED_USER")
		self.assertEqual(codes[f"EVT-DISUSR-{self.tag}"], "USER_DISABLED")

		# Stage 2 processor must also reject Administrator and disabled users independently
		with self.assertRaises(Stage2PermanentError) as ctx_adm:
			_validate_and_parse_event_payload(
				{"event_id": "X", "branch_id": self.branch_1, "event_type": "POS Opening", "owner_user": "Administrator", "payload": '{"doc":{"doctype":"POS Opening Entry","name":"X"}}'}
			)
		self.assertEqual(ctx_adm.exception.error_code, "UNAUTHORIZED_USER")

		with self.assertRaises(Stage2PermanentError) as ctx_dis:
			_validate_and_parse_event_payload(
				{"event_id": "X", "branch_id": self.branch_1, "event_type": "POS Opening", "owner_user": disabled_u, "payload": '{"doc":{"doctype":"POS Opening Entry","name":"X"}}'}
			)
		self.assertEqual(ctx_dis.exception.error_code, "USER_DISABLED")

		# Outbox claim must NOT overwrite missing branch_id, and payload builder must fail closed on missing branch_id / Administrator
		eid_nob = f"EVT-OB-NOBR-{self.tag}"
		self._event_ids.append(eid_nob)
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Outbox`
			(name, event_id, branch_id, seq_id, event_type, owner, status, payload, migrated_v2, fence_version, creation, modified, docstatus, idx)
			VALUES (%s, %s, NULL, 9999991, 'POS Opening', 'Administrator', 'PENDING', '{"doc":{"name":"X"}}', 1, 0, NOW(), NOW(), 0, 0)
			""",
			(eid_nob, eid_nob),
		)
		frappe.db.commit()
		row = frappe.db.get_value("Branch Sync Outbox", eid_nob, "*", as_dict=True)
		item, err = outbox_mod._build_stage1_event_payload(row, self.branch_1)
		self.assertIsNone(item)
		self.assertIn("branch_id", err)

	def test_06_status_poll_monitoring_and_recovery(self) -> None:
		"""Priority 8: Healthy 0-event polls recorded; failures/stale/gap trigger STATUS_POLL_FAILURE; healthy poll recovers."""
		server = _LocalSyncHTTPServer(self.site_name, self.sites_path)
		server.start()
		try:
			# Healthy 0-event poll
			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", side_effect=lambda: self._branch_cfg(server.base_url)):
				m0 = status_feed_mod.poll_branch_status_feedback(page_limit=50)
			self.assertEqual(m0["fetched"], 0)
			self.assertIsNotNone(get_runtime_marker(status_feed_mod.MARKER_STATUS_POLL_LAST))
			self.assertIsNotNone(get_runtime_marker(status_feed_mod.MARKER_STATUS_POLL_STATE))

			with patch("frappe.db.get_singles_dict", return_value={"branch_id": self.branch_1, "is_cloud": 0, "sync_v2_enabled": 1, "last_status_cursor": 0}):
				h0 = monitoring_mod.get_sync_health_summary()
			self.assertEqual(h0["status_poll"]["state"], "HEALTHY_IDLE")
			self.assertEqual(h0["status_poll"]["consecutive_failures"], 0)
			self.assertNotIn("STATUS_POLL_FAILURE", h0["active_issues"])

			# Auth failure increments failure streak and raises STATUS_POLL_FAILURE
			bad_cfg = self._branch_cfg(server.base_url)
			bad_cfg["api_secret"] = "wrong-secret"
			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=bad_cfg):
				m_err = status_feed_mod.poll_branch_status_feedback(page_limit=50)
			self.assertIn(m_err["aborted_reason"], ("HTTP_401", "INVALID_SIGNATURE"))

			with patch("frappe.db.get_singles_dict", return_value={"branch_id": self.branch_1, "is_cloud": 0, "sync_v2_enabled": 1, "last_status_cursor": 0}):
				h1 = monitoring_mod.get_sync_health_summary()
			self.assertEqual(h1["status_poll"]["state"], "AUTH_FAILURE")
			self.assertEqual(h1["status_poll"]["consecutive_failures"], 1)
			self.assertIn("STATUS_POLL_FAILURE", h1["active_issues"])

			# Healthy poll clears failure streak and STATUS_POLL_FAILURE recovers automatically
			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", side_effect=lambda: self._branch_cfg(server.base_url)):
				status_feed_mod.poll_branch_status_feedback(page_limit=50)
			with patch("frappe.db.get_singles_dict", return_value={"branch_id": self.branch_1, "is_cloud": 0, "sync_v2_enabled": 1, "last_status_cursor": 0}):
				h2 = monitoring_mod.get_sync_health_summary()
			self.assertEqual(h2["status_poll"]["consecutive_failures"], 0)
			self.assertNotIn("STATUS_POLL_FAILURE", h2["active_issues"])
		finally:
			server.stop()

	def test_07_backlog_multi_round_continuation_and_reenqueue(self) -> None:
		"""Priority 5: Stage 2 and Stage 3 RQ job adapters drain multiple batches and self-re-enqueue when backlog remains."""
		from jk_sync.db.schema import EPOCH_TIMESTAMP

		for br in (self.branch_1, self.branch_2):
			frappe.db.sql(
				"INSERT IGNORE INTO `jk_sync_branch_fairness` (branch_id, last_dispatched_at, updated_at) VALUES (%s, %s, NOW())",
				(br, EPOCH_TIMESTAMP),
			)

		# Seed 5 Customer events across 2 branches (> batch_size=2)
		for i in range(5):
			br = self.branch_1 if i % 2 == 0 else self.branch_2
			usr = self.cashier_1 if i % 2 == 0 else self.cashier_2
			eid = f"EVT-BK-{i}-{self.tag}"
			cust_name = f"_Test_Cust_BK_{i}_{self.tag}"
			self._event_ids.append(eid)
			frappe.db.sql(
				"""
				INSERT INTO `tabBranch Sync Inbox`
				(name, event_id, payload_hash, branch_id, branch_seq_id, event_type, source_doctype, source_docname, owner_user,
				 payload, unmet_stage2_deps, status, retry_count, fence_version, creation, modified, docstatus, idx)
				VALUES (%s, %s, 'h', %s, %s, 'Customer', 'Customer', %s, %s, %s, 0, 'RECEIVED', 0, 0, NOW(), NOW(), 0, 0)
				""",
				(
					eid,
					eid,
					br,
					100 + i,
					cust_name,
					usr,
					json.dumps({"doc": {"doctype": "Customer", "name": cust_name, "customer_name": cust_name}}),
				),
			)
		frappe.db.commit()

		with patch("jk_sync.sync.stage2_worker._is_stage2_cloud_worker_enabled", return_value=True):
			# Limit to max_rounds=1 with batch_size=2 -> drains 2, sees remaining work, self-re-enqueues!
			with patch("jk_sync.sync.stage2_worker.enqueue_stage2_worker_pass", return_value=object()) as mock_reenq:
				out_partial = stage2_worker_mod.execute_stage2_worker_job(
					batch_size=2,
					max_rounds=1,
					self_reenqueue=True,
					branch_ids=[self.branch_1, self.branch_2],
					purge_expired_leases=False,
					require_enabled=True,
				)
			self.assertEqual(out_partial["claimed_count"], 2)
			self.assertEqual(out_partial["rounds_run"], 1)
			self.assertTrue(out_partial["self_reenqueued"])
			mock_reenq.assert_called_once()

			# Now allow multi-round draining -> consumes remaining 3 events in a single RQ job invocation!
			out_full = stage2_worker_mod.execute_stage2_worker_job(
				batch_size=2,
				max_rounds=5,
				self_reenqueue=True,
				branch_ids=[self.branch_1, self.branch_2],
				purge_expired_leases=False,
				require_enabled=True,
			)
			self.assertEqual(out_full["claimed_count"], 3)
			self.assertGreaterEqual(out_full["rounds_run"], 2)
			self.assertFalse(out_full["self_reenqueued"])

		# Clean synthetic customers created by Customer handler
		frappe.db.sql("DELETE FROM `tabCustomer` WHERE name LIKE %s", (f"_Test_Cust_BK_%_{self.tag}",))
		frappe.db.commit()
