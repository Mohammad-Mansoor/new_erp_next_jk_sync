"""Phase 2.10 — Real Production Backup Gap Regression Suite.

Tests fixes derived directly from real branch production failure telemetry:
1. Branch POS Invoice submission auto-resolves active Open POS Opening Entry when custom_pos_opening_entry is blank.
2. Stage 2 unlinked POS Invoice (custom_pos_opening_entry empty) wakes deterministically from in-flight POS Opening Entry in Inbox AND succeeds when covered by a Closed shift (with picklable validate bypass).
3. Stage 2 resolves renamed Item codes via Cloud Rename Log chains before ERPNext validation, while still rejecting unknown items cleanly.
4. Stage 2 processes synced Customer events idempotently (by name and customer_sync_id).
5. check_sync_readiness() detects branch_id='cloud' blockers and unmapped POS Profile User/Warehouse warnings cleanly.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt, now_datetime
from frappe.utils.nestedset import rebuild_tree

from jk_sync.sync import monitoring as monitoring_mod
from jk_sync.sync import stage2_worker as stage2_worker_mod
from jk_sync.sync.dependencies import make_anchor_doc_key
from jk_sync.sync.runtime_locks import RUNTIME_LOCK_TABLE
from jk_sync.sync.stage2_processor import process_claimed_stage2_event
from jk_sync.tests.test_phase2_8_e2e_real_http import COMPANY, CUSTOMER, PARENT_WAREHOUSE


class TestPhase210BackupGaps(FrappeTestCase):
	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.db.rollback()

		self.tag = uuid.uuid4().hex[:8].upper()
		self.branch_1 = f"BR_G1_{self.tag}"
		self.secret_1 = f"sec-{self.tag}"
		self.cashier_1 = f"g1_{self.tag.lower()}@example.com"
		self._error_log_cutoff = now_datetime()

		self._orig_cfg = {
			f: v
			for f, v in frappe.db.sql(
				"SELECT field, value FROM `tabSingles` WHERE doctype = 'Branch Sync Config'"
			)
		}
		self._orig_neg_stock = frappe.db.get_single_value("Stock Settings", "allow_negative_stock")
		self._orig_scheduler = frappe.db.get_single_value("System Settings", "enable_scheduler")

		self._warehouses: list[str] = []
		self._pos_profiles: list[str] = []
		self._items: list[str] = []
		self._customers: list[str] = []
		self._rename_logs: list[str] = []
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

		frappe.get_doc(
			{
				"doctype": "Cloud Branch Master",
				"branch_id": self.branch_1,
				"api_key": f"key_{self.branch_1}",
				"api_secret": self.secret_1,
				"is_active": 1,
			}
		).insert(ignore_permissions=True)
		self._branches.append(self.branch_1)

		frappe.get_doc(
			{
				"doctype": "User",
				"email": self.cashier_1,
				"first_name": "BackupGap",
				"last_name": self.tag,
				"enabled": 1,
				"send_welcome_email": 0,
				"branch_id": self.branch_1,
				"roles": [
					{"role": "Sales User"},
					{"role": "Accounts User"},
					{"role": "Stock User"},
					{"role": "System Manager"},
				],
			}
		).insert(ignore_permissions=True)
		self._users.append(self.cashier_1)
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
		if self._orig_scheduler is not None:
			frappe.db.set_single_value(
				"System Settings", "enable_scheduler", self._orig_scheduler, update_modified=False
			)

		for f in ("branch_id", "cloud_url", "api_key", "is_cloud", "sync_v2_enabled", "batch_size", "last_status_cursor"):
			if f in self._orig_cfg:
				frappe.db.set_single_value("Branch Sync Config", f, self._orig_cfg[f], update_modified=False)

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

		vouchers = list(
			set(
				self._sales_invoices
				+ self._merge_logs
				+ self._pos_invoices
				+ self._openings
				+ self._pos_closings
				+ self._stock_entries
			)
		)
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
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE branch_id = %s", (br,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE branch_id = %s", (br,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Outbox` WHERE branch_id = %s", (br,))

		if self._group_keys:
			frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE group_key IN %s", (tuple(self._group_keys),))
		if self._anchor_keys:
			frappe.db.sql("DELETE FROM `jk_sync_dep_anchor` WHERE doc_key IN %s", (tuple(self._anchor_keys),))
		if self._rename_logs:
			frappe.db.sql("DELETE FROM `tabCloud Rename Log` WHERE name IN %s", (tuple(self._rename_logs),))

		frappe.db.sql(f"DELETE FROM {RUNTIME_LOCK_TABLE} WHERE lock_name LIKE 'telemetry:%'")
		frappe.db.commit()

		for pp in self._pos_profiles:
			if frappe.db.exists("POS Profile", pp):
				frappe.db.sql("DELETE FROM `tabPOS Profile User` WHERE parent = %s", (pp,))
				frappe.db.sql("DELETE FROM `tabPOS Payment Method` WHERE parent = %s", (pp,))
				frappe.db.sql("DELETE FROM `tabPOS Profile` WHERE name = %s", (pp,))

		for cust in self._customers:
			if frappe.db.exists("Customer", cust):
				frappe.delete_doc("Customer", cust, force=True, ignore_permissions=True, delete_permanently=True)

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

	def _create_warehouse_and_profile(self, suffix: str) -> tuple[str, str]:
		frappe.flags.is_syncing = True
		try:
			wh = frappe.get_doc(
				{
					"doctype": "Warehouse",
					"warehouse_name": f"GapWh {suffix} {self.tag}",
					"parent_warehouse": PARENT_WAREHOUSE,
					"company": COMPANY,
					"branch_id": self.branch_1,
				}
			)
			wh.insert(ignore_permissions=True)
			self._warehouses.append(wh.name)
		finally:
			frappe.flags.is_syncing = False

		pp = frappe.get_doc(
			{
				"doctype": "POS Profile",
				"name": f"GapPP_{suffix}_{self.tag}",
				"company": COMPANY,
				"warehouse": wh.name,
				"currency": frappe.get_cached_value("Company", COMPANY, "default_currency") or "AFN",
				"selling_price_list": "Standard Selling",
				"write_off_account": frappe.get_cached_value("Company", COMPANY, "write_off_account")
				or frappe.db.get_value("Account", {"company": COMPANY, "is_group": 0, "account_type": "Expense Account"}, "name"),
				"write_off_cost_center": frappe.get_cached_value("Company", COMPANY, "cost_center"),
				"applicable_for_users": [{"user": self.cashier_1, "default": 1}],
				"payments": [{"mode_of_payment": "Cash", "default": 1}],
			}
		)
		pp.insert(ignore_permissions=True)
		self._pos_profiles.append(pp.name)
		return wh.name, pp.name

	def _create_item(self, suffix: str) -> str:
		itm = frappe.get_doc(
			{
				"doctype": "Item",
				"item_code": f"GAP_{suffix}_{self.tag}",
				"item_name": f"Gap Item {suffix} {self.tag}",
				"item_group": "All Item Groups",
				"stock_uom": "Nos",
				"is_stock_item": 1,
				"standard_rate": 100.0,
			}
		)
		itm.insert(ignore_permissions=True)
		self._items.append(itm.name)
		return itm.name

	def _insert_inbox(
		self,
		*,
		seq: int,
		event_type: str,
		doctype: str,
		docname: str,
		doc_dict: dict,
		status: str = "RECEIVED",
	) -> str:
		from jk_sync.db.schema import EPOCH_TIMESTAMP

		frappe.db.sql(
			"INSERT IGNORE INTO `jk_sync_branch_fairness` (branch_id, last_dispatched_at, updated_at) VALUES (%s, %s, NOW())",
			(self.branch_1, EPOCH_TIMESTAMP),
		)
		eid = f"EV-{self.tag}-{seq}-{uuid.uuid4().hex[:6]}"
		self._event_ids.append(eid)
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox`
			(name, event_id, payload_hash, branch_id, branch_seq_id, event_type,
			 source_doctype, source_docname, owner_user, payload, unmet_stage2_deps,
			 status, retry_count, fence_version, creation, modified, docstatus, idx)
			VALUES (%s, %s, 'h', %s, %s, %s, %s, %s, %s, %s, 0, %s, 0, 0, NOW(), NOW(), 0, 0)
			""",
			(
				eid,
				eid,
				self.branch_1,
				seq,
				event_type,
				doctype,
				docname,
				self.cashier_1,
				json.dumps({"doc": doc_dict}),
				status,
			),
		)
		return eid

	def test_01_branch_pos_invoice_submit_auto_populates_opening_entry(self) -> None:
		"""Local POS Invoice submit resolves active Open POS Opening Entry automatically into Outbox V2."""
		wh, pp = self._create_warehouse_and_profile("E1")
		item = self._create_item("E1")
		frappe.db.set_single_value("Branch Sync Config", "branch_id", self.branch_1, update_modified=False)
		frappe.db.set_single_value("Branch Sync Config", "cloud_url", "http://127.0.0.1:8000", update_modified=False)
		frappe.db.set_single_value("Branch Sync Config", "is_cloud", 0, update_modified=False)
		frappe.db.set_single_value("Branch Sync Config", "sync_v2_enabled", 1, update_modified=False)
		frappe.db.set_single_value("Stock Settings", "allow_negative_stock", 1, update_modified=False)
		frappe.db.commit()

		frappe.set_user(self.cashier_1)
		poe = frappe.get_doc(
			{
				"doctype": "POS Opening Entry",
				"period_start_date": now_datetime(),
				"company": COMPANY,
				"user": self.cashier_1,
				"pos_profile": pp,
				"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0}],
			}
		)
		poe.insert(ignore_permissions=True)
		poe.submit()
		self._openings.append(poe.name)

		inv = frappe.get_doc(
			{
				"doctype": "POS Invoice",
				"company": COMPANY,
				"customer": CUSTOMER,
				"pos_profile": pp,
				"is_pos": 1,
				"items": [{"item_code": item, "qty": 1.0, "rate": 100.0, "warehouse": wh}],
			}
		)
		inv.set_missing_values()
		inv.calculate_taxes_and_totals()
		tot = flt(inv.rounded_total or inv.grand_total)
		inv.set("payments", [])
		inv.append("payments", {"mode_of_payment": "Cash", "amount": tot})
		inv.paid_amount = tot
		inv.custom_pos_opening_entry = None
		inv.insert(ignore_permissions=True)
		inv.submit()
		self._pos_invoices.append(inv.name)
		frappe.db.commit()

		outbox_row = frappe.db.get_value(
			"Branch Sync Outbox",
			{"branch_id": self.branch_1, "source_docname": inv.name},
			["name", "pos_opening_entry", "payload"],
			as_dict=True,
		)
		self.assertIsNotNone(outbox_row)
		self.assertEqual(outbox_row["pos_opening_entry"], poe.name)
		payload_doc = json.loads(outbox_row["payload"])["doc"]
		self.assertEqual(payload_doc.get("custom_pos_opening_entry"), poe.name)
		self.assertEqual(
			frappe.db.get_value("POS Invoice", inv.name, "custom_pos_opening_entry"),
			poe.name,
		)

		for (nm,) in frappe.db.sql(
			"SELECT name FROM `tabBranch Sync Outbox` WHERE branch_id = %s",
			(self.branch_1,),
		):
			self._event_ids.append(nm)

	def test_02_stage2_unlinked_invoice_wakes_from_inflight_opening_and_survives_closed_shift(self) -> None:
		"""Unlinked POS Invoice registers POS Opening dependency from Inbox AND succeeds if covered by Closed shift."""
		wh, pp = self._create_warehouse_and_profile("U2")
		item = self._create_item("U2")
		inv1_name = f"{self.branch_1}-UNL1-{self.tag}"
		inv2_name = f"{self.branch_1}-UNL2-{self.tag}"
		open_name = f"{self.branch_1}-OPE2-{self.tag}"
		self._pos_invoices.extend([inv1_name, inv2_name])
		self._openings.append(open_name)
		self._anchor_keys.extend(
			[
				make_anchor_doc_key("POS Opening Entry", open_name),
				make_anchor_doc_key("POS Invoice", inv1_name),
				make_anchor_doc_key("POS Invoice", inv2_name),
			]
		)

		open_dt = "2026-10-18 09:00:00"
		open_doc = {
			"doctype": "POS Opening Entry",
			"name": open_name,
			"period_start_date": open_dt,
			"company": COMPANY,
			"user": self.cashier_1,
			"pos_profile": pp,
			"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0}],
		}
		inv1_doc = {
			"doctype": "POS Invoice",
			"name": inv1_name,
			"company": COMPANY,
			"customer": CUSTOMER,
			"pos_profile": pp,
			"is_pos": 1,
			"set_posting_time": 1,
			"posting_date": "2026-10-18",
			"posting_time": "10:00:00",
			"items": [{"item_code": item, "qty": 1.0, "rate": 100.0, "warehouse": wh}],
			"payments": [{"mode_of_payment": "Cash", "amount": 100.0}],
		}
		# Insert unlinked POS Invoice (seq=1) BEFORE in-flight POS Opening (seq=2)
		eid_inv1 = self._insert_inbox(
			seq=1, event_type="POS Invoice", doctype="POS Invoice", docname=inv1_name, doc_dict=inv1_doc
		)
		eid_open = self._insert_inbox(
			seq=2, event_type="POS Opening", doctype="POS Opening Entry", docname=open_name, doc_dict=open_doc
		)
		frappe.db.commit()

		# Simulate Stage 2 claiming inv1 before open_doc runs -> must defer on explicit POS Opening Entry!
		now_ts = now_datetime()
		tok = str(uuid.uuid4())
		frappe.db.sql(
			"""
			UPDATE `tabBranch Sync Inbox`
			SET status = 'STAGE2_PROCESSING', locked_by = 'w1', claim_token = %s,
			    locked_at = %s, lease_expires_at = %s, fence_version = 1
			WHERE event_id = %s
			""",
			(tok, now_ts, now_ts + timedelta(seconds=120), eid_inv1),
		)
		frappe.db.commit()
		res_defer = process_claimed_stage2_event(
			eid_inv1,
			worker_id="w1",
			claim_token=tok,
			expected_fence_version=1,
			now=now_ts,
		)
		self.assertEqual(res_defer.outcome, "DEFERRED")
		self.assertEqual(res_defer.missing_dependency, ("POS Opening Entry", open_name, "STAGE2"))

		# Process Opening Entry -> completes & queues L9 unblock -> drain + next pass processes unlinked POS Invoice!
		stage2_worker_mod.run_stage2_worker_pass(branch_ids=[self.branch_1], batch_size=10)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_open, "status"), "PROCESSED")
		from jk_sync.sync.dependencies import drain_dependency_recompute_batch

		drain_dependency_recompute_batch(limit=20, event_ids_filter=[eid_inv1])
		stage2_worker_mod.run_stage2_worker_pass(branch_ids=[self.branch_1], batch_size=10)
		self.assertEqual(
			frappe.db.get_value("Branch Sync Inbox", eid_inv1, "status"),
			"STAGE2_DONE",
			msg=frappe.db.get_value("Branch Sync Inbox", eid_inv1, "error_log"),
		)

		# Subcase B: Close the Opening Entry, then submit another unlinked delayed POS Invoice covered by Closed period
		frappe.set_user("Administrator")
		closing = frappe.get_doc(
			{
				"doctype": "POS Closing Entry",
				"period_start_date": open_dt,
				"period_end_date": "2026-10-18 18:00:00",
				"posting_date": "2026-10-18",
				"company": COMPANY,
				"user": self.cashier_1,
				"pos_profile": pp,
				"pos_opening_entry": open_name,
				"payment_reconciliation": [{"mode_of_payment": "Cash", "opening_amount": 0, "expected_amount": 0, "closing_amount": 0}],
			}
		)
		closing.insert(ignore_permissions=True)
		closing.submit()
		self._pos_closings.append(closing.name)
		frappe.db.commit()

		inv2_doc = {
			"doctype": "POS Invoice",
			"name": inv2_name,
			"company": COMPANY,
			"customer": CUSTOMER,
			"pos_profile": pp,
			"is_pos": 1,
			"set_posting_time": 1,
			"posting_date": "2026-10-18",
			"posting_time": "12:00:00",
			"items": [{"item_code": item, "qty": 1.0, "rate": 100.0, "warehouse": wh}],
			"payments": [{"mode_of_payment": "Cash", "amount": 100.0}],
		}
		eid_inv2 = self._insert_inbox(
			seq=3, event_type="POS Invoice", doctype="POS Invoice", docname=inv2_name, doc_dict=inv2_doc
		)
		frappe.db.commit()

		stage2_worker_mod.run_stage2_worker_pass(branch_ids=[self.branch_1], batch_size=10)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_inv2, "status"), "STAGE2_DONE")
		self.assertEqual(int(frappe.db.get_value("POS Invoice", inv2_name, "docstatus") or 0), 1)

	def test_03_stage2_resolves_renamed_item_via_cloud_rename_log_and_rejects_unknown_item(self) -> None:
		"""Old branch item codes resolve through multi-hop Cloud Rename Log; genuinely unknown items still fail cleanly."""
		wh, pp = self._create_warehouse_and_profile("RN3")
		real_item = self._create_item("NEW3")
		old_code = f"OLD1_{self.tag}"
		mid_code = f"MID1_{self.tag}"

		for old_n, new_n, idx in ((old_code, mid_code, 1), (mid_code, real_item, 2)):
			crl = frappe.get_doc(
				{
					"doctype": "Cloud Rename Log",
					"reference_doctype": "Item",
					"old_name": old_n,
					"new_name": new_n,
					"status": "Success",
				}
			)
			crl.insert(ignore_permissions=True)
			self._rename_logs.append(crl.name)

		open_name = f"{self.branch_1}-OPEN3-{self.tag}"
		inv_ok_name = f"{self.branch_1}-INVOK3-{self.tag}"
		inv_bad_name = f"{self.branch_1}-INVBAD3-{self.tag}"
		self._openings.append(open_name)
		self._pos_invoices.extend([inv_ok_name, inv_bad_name])
		self._anchor_keys.extend(
			[
				make_anchor_doc_key("POS Opening Entry", open_name),
				make_anchor_doc_key("POS Invoice", inv_ok_name),
			]
		)

		open_doc = {
			"doctype": "POS Opening Entry",
			"name": open_name,
			"period_start_date": "2026-10-18 08:00:00",
			"company": COMPANY,
			"user": self.cashier_1,
			"pos_profile": pp,
			"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0}],
		}
		inv_ok_doc = {
			"doctype": "POS Invoice",
			"name": inv_ok_name,
			"company": COMPANY,
			"customer": CUSTOMER,
			"pos_profile": pp,
			"is_pos": 1,
			"custom_pos_opening_entry": open_name,
			"items": [{"item_code": old_code, "qty": 1.0, "rate": 100.0, "warehouse": wh}],
			"payments": [{"mode_of_payment": "Cash", "amount": 100.0}],
		}
		inv_bad_doc = {
			"doctype": "POS Invoice",
			"name": inv_bad_name,
			"company": COMPANY,
			"customer": CUSTOMER,
			"pos_profile": pp,
			"is_pos": 1,
			"custom_pos_opening_entry": open_name,
			"items": [{"item_code": f"UNKNOWN_{self.tag}", "qty": 1.0, "rate": 100.0, "warehouse": wh}],
			"payments": [{"mode_of_payment": "Cash", "amount": 100.0}],
		}
		self._insert_inbox(seq=1, event_type="POS Opening", doctype="POS Opening Entry", docname=open_name, doc_dict=open_doc)
		eid_ok = self._insert_inbox(seq=2, event_type="POS Invoice", doctype="POS Invoice", docname=inv_ok_name, doc_dict=inv_ok_doc)
		eid_bad = self._insert_inbox(seq=3, event_type="POS Invoice", doctype="POS Invoice", docname=inv_bad_name, doc_dict=inv_bad_doc)
		frappe.db.commit()

		stage2_worker_mod.run_stage2_worker_pass(branch_ids=[self.branch_1], batch_size=10)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_ok, "status"), "STAGE2_DONE")
		persisted_items = frappe.get_all("POS Invoice Item", filters={"parent": inv_ok_name}, pluck="item_code")
		self.assertEqual(persisted_items, [real_item])

		bad_status = frappe.db.get_value("Branch Sync Inbox", eid_bad, "status")
		self.assertIn(bad_status, ("STAGE2_RETRY_WAIT", "DEAD_LETTER"))

	def test_04_stage2_customer_event_idempotent_create_and_reconcile(self) -> None:
		"""Customer events process cleanly and reconcile idempotently on duplicate/customer_sync_id."""
		cust_name = f"Branch Cust {self.tag}"
		self._customers.append(cust_name)
		self._anchor_keys.append(make_anchor_doc_key("Customer", cust_name))
		sync_uuid = str(uuid.uuid4())

		cust_group = frappe.db.get_value("Customer Group", {"is_group": 0}, "name") or "Individual"
		territory = frappe.db.get_value("Territory", {"is_group": 0}, "name") or "Rest Of The World"
		cust_doc = {
			"doctype": "Customer",
			"name": cust_name,
			"customer_name": cust_name,
			"customer_type": "Individual",
			"customer_group": cust_group,
			"territory": territory,
			"customer_sync_id": sync_uuid,
		}
		eid1 = self._insert_inbox(seq=1, event_type="Customer", doctype="Customer", docname=cust_name, doc_dict=cust_doc)
		eid2 = self._insert_inbox(seq=2, event_type="Customer", doctype="Customer", docname=cust_name, doc_dict=cust_doc)
		frappe.db.commit()

		stage2_worker_mod.run_stage2_worker_pass(branch_ids=[self.branch_1], batch_size=10)
		self.assertEqual(
			frappe.db.get_value("Branch Sync Inbox", eid1, "status"),
			"PROCESSED",
			msg=frappe.db.get_value("Branch Sync Inbox", eid1, "error_log"),
		)
		self.assertEqual(
			frappe.db.get_value("Branch Sync Inbox", eid2, "status"),
			"PROCESSED",
			msg=frappe.db.get_value("Branch Sync Inbox", eid2, "error_log"),
		)
		self.assertTrue(frappe.db.exists("Customer", cust_name))

	def test_05_check_sync_readiness_detects_branch_cloud_misconfig_and_unmapped_users(self) -> None:
		"""check_sync_readiness() flags branch_id='cloud' blockers and missing User/Warehouse branch mappings."""
		wh, pp = self._create_warehouse_and_profile("RD5")
		frappe.db.set_value("Warehouse", wh, "branch_id", None, update_modified=False)
		frappe.db.set_value("User", self.cashier_1, "branch_id", None, update_modified=False)
		frappe.db.set_single_value("System Settings", "enable_scheduler", 1, update_modified=False)
		frappe.db.set_single_value("Branch Sync Config", "is_cloud", 0, update_modified=False)
		frappe.db.set_single_value("Branch Sync Config", "sync_v2_enabled", 1, update_modified=False)
		frappe.db.set_single_value("Branch Sync Config", "branch_id", "cloud", update_modified=False)
		frappe.db.set_single_value("Branch Sync Config", "cloud_url", "https://cloud.example.com", update_modified=False)
		frappe.db.set_single_value("Branch Sync Config", "api_key", "k1", update_modified=False)
		frappe.db.set_single_value("Branch Sync Config", "api_secret", "s1", update_modified=False)
		frappe.db.commit()

		report = monitoring_mod.check_sync_readiness()
		self.assertFalse(report["ready"])
		self.assertEqual(report["role"], "branch")
		self.assertTrue(any("branch_id='cloud'" in b for b in report["blockers"]))
		self.assertTrue(any(u["user"] == self.cashier_1 for u in report["unmapped_pos_users"]))
		self.assertTrue(any(w["warehouse"] == wh for w in report["unmapped_pos_warehouses"]))

		# Fix mappings -> ready becomes True!
		frappe.db.set_value("Warehouse", wh, "branch_id", self.branch_1, update_modified=False)
		frappe.db.set_value("User", self.cashier_1, "branch_id", self.branch_1, update_modified=False)
		frappe.db.set_single_value("Branch Sync Config", "branch_id", self.branch_1, update_modified=False)
		frappe.db.commit()

		report_ok = monitoring_mod.check_sync_readiness()
		self.assertTrue(report_ok["ready"])
		self.assertEqual(report_ok["blockers"], [])
