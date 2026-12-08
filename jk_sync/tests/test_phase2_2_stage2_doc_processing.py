"""Phase 2.2 (Step 4) tests: Fenced Stage 2 ERPNext document processing for
POS Opening Entry, POS Invoice, POS Exchange, and POS Closing Entry.

All 18 tests run against real MariaDB on `development.localhost` exclusively without modifying
`Branch Sync Config` (`is_cloud=0`, `sync_v2_enabled=0`) or any of the 32 legacy Inbox rows.
All disposable ERPNext and Sync v2 records are cleaned up in `tearDown()`.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt

from jahan_kodak.api.pos_consolidation import consolidate_single_pos_invoice_in_tx
from jk_sync.db.schema import EPOCH_TIMESTAMP
from jk_sync.db.tx import FencingLostError, STAGE2_TIMEOUTS, strict_sync_transaction
from jk_sync.sync.dependencies import (
	drain_dependency_recompute_batch,
	make_anchor_doc_key,
	satisfy_anchor_in_tx,
)
from jk_sync.sync.stage2 import (
	claim_next_stage2_batch,
	make_stage2_worker_id,
	recover_expired_stage2_inbox_leases,
	release_stage2_worker_lease,
)
from jk_sync.sync.stage2_processor import (
	Stage2DocumentConflictError,
	process_claimed_stage2_event,
)
from jk_sync.sync.validators import MultiWarehouseNotAllowedError, WarehouseValidationError


COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
POS_PROFILE_A = "Kabul Cash Register"
WAREHOUSE_A = "Kabul Center - JK"
POS_PROFILE_B = "Karte naw branch"
WAREHOUSE_B = "Karteh Naw - JK"


class TestPhase22Stage2DocProcessing(FrappeTestCase):
	"""Real-MariaDB verification of all 18 Phase 2.2 Step 4 requirements."""

	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.db.rollback()

		self._run_tag = uuid.uuid4().hex[:8].upper()
		self._branches: list[str] = []
		self._event_ids: list[str] = []
		self._anchor_keys: list[str] = []
		self._worker_ids: list[str] = []
		self._users: list[str] = []
		self._items: list[str] = []
		self._bundles: list[str] = []
		self._pos_closings: list[str] = []
		self._pos_exchanges: list[str] = []
		self._pos_invoices: list[str] = []
		self._pos_openings: list[str] = []
		self._merge_logs: list[str] = []
		self._sales_invoices: list[str] = []

		# Primary disposable branch, cashier, and stock item for complete isolation
		self.branch_1 = self._register_branch("B1")
		self.branch_2 = self._register_branch("B2")
		self.cashier_1 = self._create_cashier("c1", self.branch_1)
		self.cashier_2 = self._create_cashier("c2", self.branch_2)
		self.item_a = self._create_item(f"_Test_S2S4_ItemA_{self._run_tag}", is_stock_item=1)
		self.item_b = self._create_item(f"_Test_S2S4_ItemB_{self._run_tag}", is_stock_item=1)
		frappe.db.commit()

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		else:
			frappe.db.rollback()

		# Collect any Merge Logs / Sales Invoices created from our disposable POS Invoices
		if self._pos_invoices:
			extra_sis = [
				r[0]
				for r in frappe.db.sql(
					"SELECT DISTINCT `consolidated_invoice` FROM `tabPOS Invoice` WHERE `name` IN %s AND IFNULL(`consolidated_invoice`, '') != ''",
					(tuple(self._pos_invoices),),
				)
			]
			for si in extra_sis:
				if si not in self._sales_invoices:
					self._sales_invoices.append(si)

			extra_mls = [
				r[0]
				for r in frappe.db.sql(
					"SELECT DISTINCT `parent` FROM `tabPOS Invoice Reference` WHERE `parenttype` = 'POS Invoice Merge Log' AND `pos_invoice` IN %s",
					(tuple(self._pos_invoices),),
				)
			]
			for ml in extra_mls:
				if ml not in self._merge_logs:
					self._merge_logs.append(ml)

		# Clean ERPNext ledgers & docs in reverse dependency order
		if self._sales_invoices:
			sis = tuple(self._sales_invoices)
			frappe.db.sql("DELETE FROM `tabGL Entry` WHERE `voucher_type` = 'Sales Invoice' AND `voucher_no` IN %s", (sis,))
			frappe.db.sql("DELETE FROM `tabStock Ledger Entry` WHERE `voucher_type` = 'Sales Invoice' AND `voucher_no` IN %s", (sis,))
			frappe.db.sql("DELETE FROM `tabPayment Ledger Entry` WHERE `voucher_type` = 'Sales Invoice' AND `voucher_no` IN %s", (sis,))
			frappe.db.sql("DELETE FROM `tabSales Invoice Payment` WHERE `parent` IN %s", (sis,))
			frappe.db.sql("DELETE FROM `tabSales Taxes and Charges` WHERE `parent` IN %s", (sis,))
			frappe.db.sql("DELETE FROM `tabPacked Item` WHERE `parenttype` = 'Sales Invoice' AND `parent` IN %s", (sis,))
			frappe.db.sql("DELETE FROM `tabSales Invoice Item` WHERE `parent` IN %s", (sis,))
			frappe.db.sql("DELETE FROM `tabSales Invoice` WHERE `name` IN %s", (sis,))

		if self._merge_logs:
			mls = tuple(self._merge_logs)
			frappe.db.sql("DELETE FROM `tabPOS Invoice Reference` WHERE `parenttype` = 'POS Invoice Merge Log' AND `parent` IN %s", (mls,))
			frappe.db.sql("DELETE FROM `tabPOS Invoice Merge Log` WHERE `name` IN %s", (mls,))

		if self._pos_closings:
			clos = tuple(self._pos_closings)
			frappe.db.sql("DELETE FROM `tabPOS Invoice Reference` WHERE `parent` IN %s", (clos,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry Detail` WHERE `parent` IN %s", (clos,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry Taxes` WHERE `parent` IN %s", (clos,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry` WHERE `name` IN %s", (clos,))

		if self._pos_exchanges:
			exchs = tuple(self._pos_exchanges)
			frappe.db.sql("DELETE FROM `tabPOS Exchange Item` WHERE `parent` IN %s", (exchs,))
			frappe.db.sql("DELETE FROM `tabPOS Exchange Payment` WHERE `parent` IN %s", (exchs,))
			frappe.db.sql("DELETE FROM `tabPOS Exchange` WHERE `name` IN %s", (exchs,))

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

		if self._bundles:
			bs = tuple(self._bundles)
			frappe.db.sql("DELETE FROM `tabProduct Bundle Item` WHERE `parent` IN %s", (bs,))
			frappe.db.sql("DELETE FROM `tabProduct Bundle` WHERE `name` IN %s", (bs,))

		if self._items:
			its = tuple(self._items)
			frappe.db.sql("DELETE FROM `tabBin` WHERE `item_code` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabUOM Conversion Detail` WHERE `parent` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabItem Default` WHERE `parent` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabItem Price` WHERE `item_code` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabItem` WHERE `name` IN %s", (its,))

		# Clean Sync v2 operational tables
		frappe.db.sql("DELETE FROM `jk_sync_dlq_propagation` WHERE `root_docname` LIKE %s", (f"%{self._run_tag}%",))
		if self._event_ids:
			eids = tuple(self._event_ids)
			frappe.db.sql("DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` IN %s", (eids,))
			frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `event_id` IN %s", (eids,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s", (eids,))
		if self._branches:
			brs = tuple(self._branches)
			non_stock_keys = tuple(f"S3::NON_STOCK::{b}" for b in brs)
			frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE `group_key` IN %s", (non_stock_keys,))
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `jk_sync_branch_fairness` WHERE `branch_id` IN %s", (brs,))
		if self._worker_ids:
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` IN %s", (tuple(self._worker_ids),))
		if self._anchor_keys:
			frappe.db.sql("DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` IN %s", (tuple(self._anchor_keys),))
		frappe.db.sql("DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` LIKE %s", (f"%{self._run_tag}%",))

		for email in self._users:
			if frappe.db.exists("User", email):
				frappe.delete_doc("User", email, force=True, ignore_permissions=True)

		for br in self._branches:
			if frappe.db.exists("Cloud Branch Master", br):
				frappe.delete_doc("Cloud Branch Master", br, force=True, ignore_permissions=True)
			frappe.db.sql(
				"DELETE FROM `__Auth` WHERE `doctype` = 'Cloud Branch Master' AND `name` = %s",
				(br,),
			)

		frappe.db.commit()

		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0)
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0)

	# ------------------------------------------------------------------
	# Disposable fixture builders
	# ------------------------------------------------------------------
	def _register_branch(self, label: str) -> str:
		br = f"P22S4_{self._run_tag}_{label}"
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
		email = f"p22s4_{label}_{self._run_tag.lower()}@example.com"
		self._users.append(email)
		if not frappe.db.exists("User", email):
			frappe.get_doc(
				{
					"doctype": "User",
					"email": email,
					"first_name": "P22S4",
					"last_name": label,
					"enabled": 1,
					"send_welcome_email": 0,
					"branch_id": branch_id,
					"roles": [{"role": "Sales User"}, {"role": "Accounts User"}],
				}
			).insert(ignore_permissions=True)
		return email

	def _create_item(self, item_code: str, *, is_stock_item: int = 1) -> str:
		self._items.append(item_code)
		if not frappe.db.exists("Item", item_code):
			frappe.get_doc(
				{
					"doctype": "Item",
					"item_code": item_code,
					"item_name": item_code,
					"item_group": "All Item Groups",
					"stock_uom": "Nos",
					"is_stock_item": is_stock_item,
					"is_sales_item": 1,
					"standard_rate": 100.0,
				}
			).insert(ignore_permissions=True)
		return item_code

	def _new_worker(self, label: str) -> str:
		wid = make_stage2_worker_id(f"P22S4-{self._run_tag}-{label}")
		self._worker_ids.append(wid)
		return wid

	def _enqueue_inbox(
		self,
		*,
		branch_id: str,
		branch_seq_id: int,
		event_type: str,
		source_doctype: str,
		source_docname: str,
		owner_user: str,
		doc_dict: dict,
		stage2_priority: int = 20,
		unmet_stage2_deps: int = 0,
	) -> str:
		eid = f"S2S4E-{self._run_tag}-{uuid.uuid4().hex[:10]}"
		self._event_ids.append(eid)
		self._anchor_keys.append(make_anchor_doc_key(source_doctype, source_docname))
		now = frappe.utils.now_datetime()
		payload_json = json.dumps({"doc": doc_dict}, default=str)
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox` (
				`name`, `creation`, `modified`, `modified_by`, `owner`, `docstatus`, `idx`,
				`event_id`, `branch_id`, `branch_seq_id`, `event_type`, `status`,
				`payload_hash`, `source_doctype`, `source_docname`, `owner_user`,
				`stage2_priority`, `unmet_stage2_deps`, `unmet_stage3_deps`,
				`fence_version`, `retry_count`,
				`warehouses_verified`, `migrated_v2`, `awaiting_legacy_payload`, `legacy_hash_missing`,
				`payload`
			)
			VALUES (
				%s, %s, %s, %s, %s, 0, 0,
				%s, %s, %s, %s, 'RECEIVED',
				%s, %s, %s, %s,
				%s, %s, 0,
				0, 0,
				0, 1, 0, 0,
				%s
			)
			""",
			(
				eid, now, now, owner_user, owner_user,
				eid, branch_id, branch_seq_id, event_type,
				f"hash-{eid}", source_doctype, source_docname, owner_user,
				stage2_priority, unmet_stage2_deps, payload_json,
			),
		)
		return eid

	def _opening_doc_dict(
		self,
		*,
		name: str | None = None,
		pos_profile: str = POS_PROFILE_A,
		user: str | None = None,
		opening_amount: float = 100.0,
	) -> dict:
		dname = name or f"{self.branch_1}-POE-{self._run_tag}-{uuid.uuid4().hex[:6]}"
		self._pos_openings.append(dname)
		return {
			"doctype": "POS Opening Entry",
			"name": dname,
			"company": COMPANY,
			"pos_profile": pos_profile,
			"user": user or self.cashier_1,
			"period_start_date": "2026-10-22 08:00:00",
			"posting_date": "2026-10-22",
			"balance_details": [{"mode_of_payment": "Cash", "opening_amount": opening_amount}],
		}

	def _invoice_doc_dict(
		self,
		*,
		name: str | None = None,
		pos_profile: str = POS_PROFILE_A,
		items: list[dict] | None = None,
		packed_items: list[dict] | None = None,
		is_return: int = 0,
		return_against: str | None = None,
		custom_pos_opening_entry: str | None = None,
		posting_date: str = "2026-10-22",
		posting_time: str = "11:22:33",
		consolidated_invoice: str | None = None,
	) -> dict:
		dname = name or f"{self.branch_1}-PSINV-{self._run_tag}-{uuid.uuid4().hex[:6]}"
		self._pos_invoices.append(dname)
		wh = WAREHOUSE_A if pos_profile == POS_PROFILE_A else WAREHOUSE_B
		item_rows = items or [
			{
				"item_code": self.item_a,
				"qty": -1 if is_return else 1,
				"rate": 100.0,
				"warehouse": wh,
			}
		]
		total = sum(flt(r.get("qty", 0)) * flt(r.get("rate", 100.0)) for r in item_rows)
		d = {
			"doctype": "POS Invoice",
			"name": dname,
			"company": COMPANY,
			"customer": CUSTOMER,
			"pos_profile": pos_profile,
			"is_pos": 1,
			"is_return": is_return,
			"return_against": return_against,
			"custom_pos_opening_entry": custom_pos_opening_entry,
			"set_posting_time": 1,
			"posting_date": posting_date,
			"posting_time": posting_time,
			"consolidated_invoice": consolidated_invoice,
			"items": item_rows,
			"payments": [{"mode_of_payment": "Cash", "amount": total}],
			"paid_amount": total,
			"grand_total": total,
		}
		if packed_items is not None:
			d["packed_items"] = packed_items
		return d

	def _claim_and_process_one(
		self,
		*,
		branch_id: str | None = None,
		worker_label: str = "W",
		now: datetime | None = None,
		auto_defer_missing_dependencies: bool = True,
	):
		br = branch_id or self.branch_1
		wid = self._new_worker(worker_label)
		batch = claim_next_stage2_batch(worker_id=wid, batch_size=1, now=now, branch_ids=[br])
		self.assertIsNotNone(batch, f"Expected an eligible Stage 2 event on branch {br}")
		try:
			res = process_claimed_stage2_event(
				batch.events[0].event_id,
				worker_id=wid,
				claim_token=batch.claim_token,
				expected_fence_version=batch.events[0].fence_version,
				now=now,
				auto_defer_missing_dependencies=auto_defer_missing_dependencies,
			)
			return batch, res
		finally:
			release_stage2_worker_lease(wid, batch.claim_token)

	def _seed_submitted_opening_via_stage2(self, *, pos_profile: str = POS_PROFILE_A, seq: int = 1) -> str:
		open_dict = self._opening_doc_dict(pos_profile=pos_profile, user=self.cashier_1)
		self._enqueue_inbox(
			branch_id=self.branch_1,
			branch_seq_id=seq,
			event_type="POS Opening",
			source_doctype="POS Opening Entry",
			source_docname=open_dict["name"],
			owner_user=self.cashier_1,
			doc_dict=open_dict,
			stage2_priority=10,
		)
		frappe.db.commit()
		_, res = self._claim_and_process_one(worker_label=f"OPEN_{seq}")
		self.assertEqual(res.outcome, "COMPLETED")
		return open_dict["name"]

	# ------------------------------------------------------------------
	# Test 1: POS Opening Entry successful processing
	# ------------------------------------------------------------------
	def test_01_pos_opening_entry_successful_processing(self) -> None:
		open_dict = self._opening_doc_dict(pos_profile=POS_PROFILE_A, user=self.cashier_1)
		eid = self._enqueue_inbox(
			branch_id=self.branch_1,
			branch_seq_id=1,
			event_type="POS Opening",
			source_doctype="POS Opening Entry",
			source_docname=open_dict["name"],
			owner_user=self.cashier_1,
			doc_dict=open_dict,
			stage2_priority=10,
		)
		frappe.db.commit()

		_, res = self._claim_and_process_one(worker_label="T01")
		self.assertEqual(res.outcome, "COMPLETED")
		self.assertEqual(res.reconciliation_mode, "CREATED")
		self.assertEqual(res.new_inbox_status, "PROCESSED")
		self.assertEqual(res.remote_doctype, "POS Opening Entry")
		self.assertEqual(res.remote_docname, open_dict["name"])

		poe = frappe.get_doc("POS Opening Entry", open_dict["name"])
		self.assertEqual(poe.docstatus, 1)
		self.assertEqual(poe.status, "Open")
		self.assertEqual(poe.owner, self.cashier_1)
		self.assertEqual(poe.user, self.cashier_1)

		anchor = frappe.db.sql(
			"SELECT stage2_done, processed FROM `jk_sync_dep_anchor` WHERE doc_key = %s",
			(make_anchor_doc_key("POS Opening Entry", open_dict["name"]),),
			as_dict=True,
		)[0]
		self.assertEqual((int(anchor["stage2_done"]), int(anchor["processed"])), (1, 1))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "PROCESSED")

	# ------------------------------------------------------------------
	# Test 2: POS Invoice successful processing (stock + service-only, zero consolidation)
	# ------------------------------------------------------------------
	def test_02_pos_invoice_successful_processing(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)
		si_before = frappe.db.count("Sales Invoice")
		ml_before = frappe.db.count("POS Invoice Merge Log")
		gle_before = frappe.db.count("GL Entry")
		sle_before = frappe.db.count("Stock Ledger Entry")

		inv_dict = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			custom_pos_opening_entry=open_name,
			posting_date="2026-10-22",
			posting_time="11:22:33",
			consolidated_invoice="BR01-LOCAL-SI-SHOULD-BE-CLEARED",
		)
		eid = self._enqueue_inbox(
			branch_id=self.branch_1,
			branch_seq_id=2,
			event_type="POS Invoice",
			source_doctype="POS Invoice",
			source_docname=inv_dict["name"],
			owner_user=self.cashier_1,
			doc_dict=inv_dict,
		)
		frappe.db.commit()

		_, res = self._claim_and_process_one(worker_label="T02_STOCK")
		self.assertEqual(res.outcome, "COMPLETED")
		self.assertEqual(res.reconciliation_mode, "CREATED")
		self.assertEqual(res.new_inbox_status, "STAGE2_DONE")  # MUST NOT be PROCESSED!
		self.assertEqual(res.authoritative_warehouse, WAREHOUSE_A)
		self.assertEqual(res.stage3_group_key, f"S3::WH::{WAREHOUSE_A}")
		self.assertEqual(res.warehouses_verified, 1)

		inv = frappe.get_doc("POS Invoice", inv_dict["name"])
		self.assertEqual(inv.docstatus, 1)
		self.assertEqual(inv.owner, self.cashier_1)
		self.assertIsNone(inv.consolidated_invoice)
		self.assertEqual(str(inv.posting_date), "2026-10-22")
		self.assertEqual(str(inv.posting_time), "11:22:33")

		# Zero consolidation / GL / SLE executed in Stage 2
		self.assertEqual(frappe.db.count("Sales Invoice"), si_before)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_before)
		self.assertEqual(frappe.db.count("GL Entry"), gle_before)
		self.assertEqual(frappe.db.count("Stock Ledger Entry"), sle_before)

		# L7 anchor has stage2_done=1, processed=0 (Stage 3 sets processed=1!)
		anchor = frappe.db.sql(
			"SELECT stage2_done, processed FROM `jk_sync_dep_anchor` WHERE doc_key = %s",
			(make_anchor_doc_key("POS Invoice", inv_dict["name"]),),
			as_dict=True,
		)[0]
		self.assertEqual((int(anchor["stage2_done"]), int(anchor["processed"])), (1, 0))

		# Service-only (non-stock) POS Invoice -> S3::NON_STOCK::{branch_1}, warehouses_verified=1
		svc_item = self._create_item(f"_Test_S2S4_Svc_{self._run_tag}", is_stock_item=0)
		svc_dict = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			items=[{"item_code": svc_item, "qty": 1, "rate": 50.0}],
			custom_pos_opening_entry=open_name,
		)
		self._enqueue_inbox(
			branch_id=self.branch_1,
			branch_seq_id=3,
			event_type="POS Invoice",
			source_doctype="POS Invoice",
			source_docname=svc_dict["name"],
			owner_user=self.cashier_1,
			doc_dict=svc_dict,
		)
		frappe.db.commit()

		_, svc_res = self._claim_and_process_one(worker_label="T02_SVC")
		self.assertEqual(svc_res.outcome, "COMPLETED")
		self.assertEqual(svc_res.new_inbox_status, "STAGE2_DONE")
		self.assertIsNone(svc_res.authoritative_warehouse)
		self.assertEqual(svc_res.stage3_group_key, f"S3::NON_STOCK::{self.branch_1}")
		self.assertEqual(svc_res.warehouses_verified, 1)

	# ------------------------------------------------------------------
	# Test 3: POS Exchange successful processing
	# ------------------------------------------------------------------
	def test_03_pos_exchange_successful_processing(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)

		orig_dict = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=orig_dict["name"],
			owner_user=self.cashier_1, doc_dict=orig_dict,
		)
		frappe.db.commit()
		self._claim_and_process_one(worker_label="T03_ORIG")

		ret_dict = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A, is_return=1, return_against=orig_dict["name"], custom_pos_opening_entry=open_name
		)
		rep_dict = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=ret_dict["name"],
			owner_user=self.cashier_1, doc_dict=ret_dict,
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=4, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=rep_dict["name"],
			owner_user=self.cashier_1, doc_dict=rep_dict,
		)
		frappe.db.commit()
		self._claim_and_process_one(worker_label="T03_RET")
		self._claim_and_process_one(worker_label="T03_REP")

		exch_name = f"{self.branch_1}-EXCH-{self._run_tag}"
		self._pos_exchanges.append(exch_name)
		exch_dict = {
			"doctype": "POS Exchange",
			"name": exch_name,
			"idempotency_key": f"IDEMP-{self._run_tag}",
			"original_invoice": orig_dict["name"],
			"return_invoice": ret_dict["name"],
			"replacement_invoice": rep_dict["name"],
			"customer": CUSTOMER,
			"company": COMPANY,
			"pos_profile": POS_PROFILE_A,
			"status": "Completed",
			"return_total": 100.0,
			"replacement_total": 100.0,
			"difference": 0.0,
			"items": [
				{"type": "Return", "item_code": self.item_a, "qty": 1, "rate": 100.0, "amount": 100.0, "is_return": 1},
				{"type": "New Sale", "item_code": self.item_a, "qty": 1, "rate": 100.0, "amount": 100.0, "is_return": 0},
			],
		}
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=5, event_type="POS Exchange",
			source_doctype="POS Exchange", source_docname=exch_name,
			owner_user=self.cashier_1, doc_dict=exch_dict, stage2_priority=30,
		)
		frappe.db.commit()

		_, res = self._claim_and_process_one(worker_label="T03_EXCH")
		self.assertEqual(res.outcome, "COMPLETED")
		self.assertEqual(res.new_inbox_status, "PROCESSED")
		self.assertEqual(res.warehouses_verified, 1)
		exch_doc = frappe.get_doc("POS Exchange", exch_name)
		self.assertEqual(exch_doc.docstatus, 1)
		self.assertEqual(exch_doc.owner, self.cashier_1)

	# ------------------------------------------------------------------
	# Test 4: POS Closing Entry processing (defers unconsolidated, submits with zero inline consolidation)
	# ------------------------------------------------------------------
	def test_04_pos_closing_entry_successful_processing(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)
		inv_dict = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_1, doc_dict=inv_dict,
		)
		frappe.db.commit()
		self._claim_and_process_one(worker_label="T04_INV")

		close_name = f"{self.branch_1}-CLO-{self._run_tag}"
		self._pos_closings.append(close_name)
		close_dict = {
			"doctype": "POS Closing Entry",
			"name": close_name,
			"company": COMPANY,
			"pos_profile": POS_PROFILE_A,
			"user": self.cashier_1,
			"pos_opening_entry": open_name,
			"period_start_date": "2026-10-22 08:00:00",
			"period_end_date": "2026-10-22 18:00:00",
			"posting_date": "2026-10-22",
			"posting_time": "18:00:00",
			"grand_total": 100.0,
			"net_total": 100.0,
			"total_quantity": 1.0,
			"pos_transactions": [
				{
					"pos_invoice": inv_dict["name"],
					"posting_date": "2026-10-22",
					"customer": CUSTOMER,
					"grand_total": 100.0,
				}
			],
			"payment_reconciliation": [
				{"mode_of_payment": "Cash", "opening_amount": 100.0, "expected_amount": 200.0, "closing_amount": 200.0}
			],
		}
		close_eid = self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Closing",
			source_doctype="POS Closing Entry", source_docname=close_name,
			owner_user=self.cashier_1, doc_dict=close_dict, stage2_priority=40,
		)
		frappe.db.commit()

		# Subcase A: POS Invoice is NOT consolidated yet -> Closing Entry MUST defer cleanly without running consolidation!
		with patch("jahan_kodak.api.realtime_pos.consolidate_single_pos_invoice_in_tx") as mock_cons:
			_, defer_res = self._claim_and_process_one(worker_label="T04_DEF")
			mock_cons.assert_not_called()
		self.assertEqual(defer_res.outcome, "DEFERRED")
		self.assertTrue(defer_res.retryable)
		self.assertEqual(defer_res.new_inbox_status, "RECEIVED")
		self.assertEqual(defer_res.missing_dependency, ("POS Invoice", inv_dict["name"], "PROCESSED"))
		self.assertFalse(frappe.db.exists("POS Closing Entry", close_name))

		# Simulate Stage 3 consolidating inv_dict["name"] and satisfying anchor at PROCESSED
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			cons_res = consolidate_single_pos_invoice_in_tx(inv_dict["name"], preserve_owner=True)
			self._merge_logs.append(cons_res.merge_log)
			self._sales_invoices.append(cons_res.consolidated_invoice)
			satisfy_anchor_in_tx("POS Invoice", inv_dict["name"], branch_id=self.branch_1, stage="PROCESSED")
		drain_dependency_recompute_batch(limit=10, event_ids_filter=[close_eid])

		# Subcase B: Now inv is consolidated -> Closing Entry submits cleanly with ZERO inline consolidation!
		with patch("jahan_kodak.api.realtime_pos.consolidate_single_pos_invoice_in_tx") as mock_cons:
			_, ok_res = self._claim_and_process_one(worker_label="T04_OK")
			mock_cons.assert_not_called()

		self.assertEqual(ok_res.outcome, "COMPLETED")
		self.assertEqual(ok_res.new_inbox_status, "PROCESSED")
		self.assertEqual(frappe.db.get_value("POS Closing Entry", close_name, "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("POS Closing Entry", close_name, "status"), "Submitted")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", open_name, "status"), "Closed")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", open_name, "pos_closing_entry"), close_name)

	# ------------------------------------------------------------------
	# Test 5: Correct synchronization flags during document hooks & restored after
	# ------------------------------------------------------------------
	def test_05_synchronization_flags_during_document_hooks(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)
		inv_dict = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_1, doc_dict=inv_dict,
		)
		frappe.db.commit()

		outbox_before = frappe.db.count("Branch Sync Outbox")
		observed_flags: list[tuple[bool, bool]] = []
		from jahan_kodak.api import realtime_pos as rt_mod
		real_auto_cons = rt_mod.auto_consolidate_pos_invoice

		def _spy_auto_cons(doc, method=None):
			observed_flags.append(
				(
					bool(getattr(frappe.flags, "is_syncing", False)),
					bool(getattr(frappe.flags, "skip_pos_auto_consolidation", False)),
				)
			)
			return real_auto_cons(doc, method)

		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		with patch("jahan_kodak.api.realtime_pos.auto_consolidate_pos_invoice", side_effect=_spy_auto_cons):
			_, res = self._claim_and_process_one(worker_label="T05")

		self.assertEqual(res.outcome, "COMPLETED")
		self.assertTrue(observed_flags, "Expected on_submit hook auto_consolidate_pos_invoice to be invoked")
		self.assertEqual(observed_flags, [(True, True)])
		self.assertEqual(frappe.db.count("Branch Sync Outbox"), outbox_before)
		# Flags cleanly restored after exit
		self.assertFalse(frappe.flags.is_syncing)
		self.assertFalse(frappe.flags.skip_pos_auto_consolidation)

	# ------------------------------------------------------------------
	# Test 6: Phase 1D single-warehouse validation before submission
	# ------------------------------------------------------------------
	def test_06_phase1d_single_warehouse_validation_before_submission(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)

		# Multi-warehouse POS Invoice -> rejected BEFORE insert
		bad_multi = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			custom_pos_opening_entry=open_name,
			items=[
				{"item_code": self.item_a, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
				{"item_code": self.item_b, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_B},
			],
		)
		eid = self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=bad_multi["name"],
			owner_user=self.cashier_1, doc_dict=bad_multi,
		)
		frappe.db.commit()

		with self.assertRaises(MultiWarehouseNotAllowedError):
			self._claim_and_process_one(worker_label="T06")

		frappe.db.rollback()
		self.assertFalse(frappe.db.exists("POS Invoice", bad_multi["name"]))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "STAGE2_PROCESSING")
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Invoice", bad_multi["name"]),))[0][0],
			0,
		)

	# ------------------------------------------------------------------
	# Test 7: Product Bundle actual packed_items[].warehouse validation (Refinement #4)
	# ------------------------------------------------------------------
	def test_07_product_bundle_warehouse_validation(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)
		bundle_item = self._create_item(f"_Test_S2S4_Bundle_{self._run_tag}", is_stock_item=0)
		self._bundles.append(bundle_item)
		frappe.get_doc(
			{
				"doctype": "Product Bundle",
				"new_item_code": bundle_item,
				"items": [
					{"item_code": self.item_a, "qty": 1},
					{"item_code": self.item_b, "qty": 2},
				],
			}
		).insert(ignore_permissions=True)
		frappe.db.commit()

		# Case A: Blank packed_items[0].warehouse while parent items[0].warehouse == WAREHOUSE_A -> REJECTED!
		blank_packed = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			custom_pos_opening_entry=open_name,
			items=[{"item_code": bundle_item, "qty": 1, "rate": 250.0, "warehouse": WAREHOUSE_A}],
			packed_items=[
				{"parent_item": bundle_item, "item_code": self.item_a, "qty": 1, "warehouse": ""},
				{"parent_item": bundle_item, "item_code": self.item_b, "qty": 2, "warehouse": WAREHOUSE_A},
			],
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=blank_packed["name"],
			owner_user=self.cashier_1, doc_dict=blank_packed,
		)
		frappe.db.commit()

		with self.assertRaises(WarehouseValidationError):
			self._claim_and_process_one(worker_label="T07_BLANK")
		self.assertFalse(frappe.db.exists("POS Invoice", blank_packed["name"]))

		# Case B: Valid Product Bundle with explicit packed_items[].warehouse == WAREHOUSE_A -> PASSES!
		valid_bundle = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			custom_pos_opening_entry=open_name,
			items=[{"item_code": bundle_item, "qty": 1, "rate": 250.0, "warehouse": WAREHOUSE_A}],
			packed_items=[
				{"parent_item": bundle_item, "item_code": self.item_a, "qty": 1, "warehouse": WAREHOUSE_A},
				{"parent_item": bundle_item, "item_code": self.item_b, "qty": 2, "warehouse": WAREHOUSE_A},
			],
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=valid_bundle["name"],
			owner_user=self.cashier_1, doc_dict=valid_bundle,
		)
		frappe.db.commit()

		_, ok_res = self._claim_and_process_one(worker_label="T07_OK")
		self.assertEqual(ok_res.outcome, "COMPLETED")
		self.assertEqual(ok_res.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(ok_res.authoritative_warehouse, WAREHOUSE_A)
		self.assertEqual(ok_res.warehouses_verified, 1)

	# ------------------------------------------------------------------
	# Test 8: Standalone return behavior
	# ------------------------------------------------------------------
	def test_08_standalone_return_behavior(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)

		# Valid standalone return matching POS Profile A warehouse -> PASSES
		ret_ok = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			is_return=1,
			return_against=None,
			custom_pos_opening_entry=open_name,
			items=[{"item_code": self.item_a, "qty": -1, "rate": 100.0, "warehouse": WAREHOUSE_A}],
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=ret_ok["name"],
			owner_user=self.cashier_1, doc_dict=ret_ok,
		)
		frappe.db.commit()

		_, res_ok = self._claim_and_process_one(worker_label="T08_OK")
		self.assertEqual(res_ok.outcome, "COMPLETED")
		self.assertEqual(res_ok.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(res_ok.authoritative_warehouse, WAREHOUSE_A)

		# Standalone return using wrong warehouse B on POS Profile A -> REJECTED
		ret_bad = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			is_return=1,
			return_against=None,
			custom_pos_opening_entry=open_name,
			items=[{"item_code": self.item_a, "qty": -1, "rate": 100.0, "warehouse": WAREHOUSE_B}],
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=ret_bad["name"],
			owner_user=self.cashier_1, doc_dict=ret_bad,
		)
		frappe.db.commit()

		with self.assertRaises(MultiWarehouseNotAllowedError):
			self._claim_and_process_one(worker_label="T08_BAD")
		self.assertFalse(frappe.db.exists("POS Invoice", ret_bad["name"]))

	# ------------------------------------------------------------------
	# Test 9: Cross-floor return validation against original invoice
	# ------------------------------------------------------------------
	def test_09_cross_floor_return_validation_against_original_invoice(self) -> None:
		open_a = self._seed_submitted_opening_via_stage2(pos_profile=POS_PROFILE_A, seq=1)
		open_b = self._seed_submitted_opening_via_stage2(pos_profile=POS_PROFILE_B, seq=2)

		orig_dict = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_a)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=orig_dict["name"],
			owner_user=self.cashier_1, doc_dict=orig_dict,
		)
		frappe.db.commit()
		self._claim_and_process_one(worker_label="T09_ORIG")

		# Valid cross-floor return: processed on Profile B, returning into original's WAREHOUSE_A -> PASSES!
		ret_xfloor = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_B,
			is_return=1,
			return_against=orig_dict["name"],
			custom_pos_opening_entry=open_b,
			items=[{"item_code": self.item_a, "qty": -1, "rate": 100.0, "warehouse": WAREHOUSE_A}],
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=4, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=ret_xfloor["name"],
			owner_user=self.cashier_1, doc_dict=ret_xfloor,
		)
		frappe.db.commit()

		_, res_ok = self._claim_and_process_one(worker_label="T09_OK")
		self.assertEqual(res_ok.outcome, "COMPLETED")
		self.assertEqual(res_ok.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(res_ok.authoritative_warehouse, WAREHOUSE_A)
		self.assertEqual(res_ok.stage3_group_key, f"S3::WH::{WAREHOUSE_A}")

		# Invalid cross-floor return: tries to return into WAREHOUSE_B -> REJECTED!
		ret_wrong = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_B,
			is_return=1,
			return_against=orig_dict["name"],
			custom_pos_opening_entry=open_b,
			items=[{"item_code": self.item_a, "qty": -1, "rate": 100.0, "warehouse": WAREHOUSE_B}],
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=5, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=ret_wrong["name"],
			owner_user=self.cashier_1, doc_dict=ret_wrong,
		)
		frappe.db.commit()

		with self.assertRaises(MultiWarehouseNotAllowedError):
			self._claim_and_process_one(worker_label="T09_BAD")
		self.assertFalse(frappe.db.exists("POS Invoice", ret_wrong["name"]))

	# ------------------------------------------------------------------
	# Test 10: Rejection of unsupported legacy multi-warehouse originals
	# ------------------------------------------------------------------
	def test_10_rejection_of_unsupported_multi_warehouse_original(self) -> None:
		open_a = self._seed_submitted_opening_via_stage2(pos_profile=POS_PROFILE_A, seq=1)

		# Create a valid 2-item submitted invoice, then simulate legacy multi-WH row in DB
		orig_dict = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			custom_pos_opening_entry=open_a,
			items=[
				{"item_code": self.item_a, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
				{"item_code": self.item_b, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
			],
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=orig_dict["name"],
			owner_user=self.cashier_1, doc_dict=orig_dict,
		)
		frappe.db.commit()
		self._claim_and_process_one(worker_label="T10_ORIG")

		orig_doc = frappe.get_doc("POS Invoice", orig_dict["name"])
		frappe.db.sql(
			"UPDATE `tabPOS Invoice Item` SET `warehouse` = %s WHERE `name` = %s",
			(WAREHOUSE_B, orig_doc.items[1].name),
		)
		frappe.db.commit()
		frappe.clear_document_cache("POS Invoice", orig_doc.name)

		ret_legacy = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			is_return=1,
			return_against=orig_doc.name,
			custom_pos_opening_entry=open_a,
			items=[{"item_code": self.item_a, "qty": -1, "rate": 100.0, "warehouse": WAREHOUSE_A}],
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=ret_legacy["name"],
			owner_user=self.cashier_1, doc_dict=ret_legacy,
		)
		frappe.db.commit()

		with self.assertRaises(MultiWarehouseNotAllowedError) as ctx:
			self._claim_and_process_one(worker_label="T10_RET")
		self.assertIn("Legacy compatibility rejection", str(ctx.exception))
		self.assertFalse(frappe.db.exists("POS Invoice", ret_legacy["name"]))

	# ------------------------------------------------------------------
	# Test 11: Missing original document remains retryable & resumes once available
	# ------------------------------------------------------------------
	def test_11_missing_original_document_remains_retryable(self) -> None:
		open_a = self._seed_submitted_opening_via_stage2(pos_profile=POS_PROFILE_A, seq=1)

		missing_orig_name = f"{self.branch_1}-LATEORIG-{self._run_tag}"
		self._pos_invoices.append(missing_orig_name)

		ret_dict = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			is_return=1,
			return_against=missing_orig_name,
			custom_pos_opening_entry=open_a,
			items=[{"item_code": self.item_a, "qty": -1, "rate": 100.0, "warehouse": WAREHOUSE_A}],
		)
		ret_eid = self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=ret_dict["name"],
			owner_user=self.cashier_1, doc_dict=ret_dict,
		)
		frappe.db.commit()

		# Attempt 1: Original missing -> deferred cleanly as retryable (NOT DEAD_LETTER!)
		_, defer_res = self._claim_and_process_one(worker_label="T11_DEF")
		self.assertEqual(defer_res.outcome, "DEFERRED")
		self.assertTrue(defer_res.retryable)
		self.assertEqual(defer_res.new_inbox_status, "RECEIVED")
		self.assertEqual(defer_res.missing_dependency, ("POS Invoice", missing_orig_name, "STAGE2"))
		self.assertFalse(frappe.db.exists("POS Invoice", ret_dict["name"]))

		# Now original invoice arrives and completes Stage 2 -> drain L9 -> return succeeds!
		orig_dict = self._invoice_doc_dict(
			name=missing_orig_name, pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_a
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=missing_orig_name,
			owner_user=self.cashier_1, doc_dict=orig_dict,
		)
		frappe.db.commit()
		_, orig_res = self._claim_and_process_one(worker_label="T11_ORIG")
		self.assertEqual(orig_res.outcome, "COMPLETED")
		self.assertEqual(orig_res.enqueued_recompute_events, (ret_eid,))

		drain_dependency_recompute_batch(limit=10, event_ids_filter=[ret_eid])
		_, ret_ok = self._claim_and_process_one(worker_label="T11_RETRY")
		self.assertEqual(ret_ok.outcome, "COMPLETED")
		self.assertEqual(ret_ok.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(frappe.db.get_value("POS Invoice", ret_dict["name"], "docstatus"), 1)

	# ------------------------------------------------------------------
	# Test 12: Duplicate submitted document is handled idempotently
	# ------------------------------------------------------------------
	def test_12_duplicate_submitted_document_handled_idempotently(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)
		inv_dict = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_1, doc_dict=inv_dict,
		)
		frappe.db.commit()
		_, first_res = self._claim_and_process_one(worker_label="T12_FIRST")
		self.assertEqual(first_res.reconciliation_mode, "CREATED")

		# Second event referencing the same already-submitted POS Invoice -> idempotent success!
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_1, doc_dict=inv_dict,
		)
		frappe.db.commit()
		_, dup_res = self._claim_and_process_one(worker_label="T12_DUP")
		self.assertEqual(dup_res.outcome, "COMPLETED")
		self.assertEqual(dup_res.reconciliation_mode, "IDEMPOTENT_SUBMITTED")
		self.assertEqual(dup_res.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(frappe.db.count("POS Invoice", {"name": inv_dict["name"]}), 1)

	# ------------------------------------------------------------------
	# Test 13: Duplicate draft document is submitted safely
	# ------------------------------------------------------------------
	def test_13_duplicate_draft_document_handled_safely(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)
		inv_dict = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)

		# Pre-insert matching Draft POS Invoice in Cloud DB (docstatus=0)
		frappe.flags.is_syncing = True
		frappe.flags.skip_pos_auto_consolidation = True
		try:
			draft_doc = frappe.get_doc(inv_dict)
			draft_doc.insert(set_name=inv_dict["name"], ignore_permissions=True)
			frappe.db.sql("UPDATE `tabPOS Invoice` SET `owner` = %s WHERE `name` = %s", (self.cashier_1, draft_doc.name))
			frappe.db.commit()
		finally:
			frappe.flags.is_syncing = False
			frappe.flags.skip_pos_auto_consolidation = False

		self.assertEqual(frappe.db.get_value("POS Invoice", inv_dict["name"], "docstatus"), 0)

		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_1, doc_dict=inv_dict,
		)
		frappe.db.commit()

		_, res = self._claim_and_process_one(worker_label="T13")
		self.assertEqual(res.outcome, "COMPLETED")
		self.assertEqual(res.reconciliation_mode, "SUBMITTED_EXISTING_DRAFT")
		self.assertEqual(res.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(frappe.db.get_value("POS Invoice", inv_dict["name"], "docstatus"), 1)
		self.assertIsNone(frappe.db.get_value("POS Invoice", inv_dict["name"], "consolidated_invoice"))

	# ------------------------------------------------------------------
	# Test 14: Conflicting existing document is NOT silently accepted
	# ------------------------------------------------------------------
	def test_14_conflicting_existing_document_not_silently_accepted(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)
		inv_dict = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)

		# Pre-create submitted doc with owner=cashier_1, grand_total=100, NO anchor
		frappe.flags.is_syncing = True
		frappe.flags.skip_pos_auto_consolidation = True
		try:
			d = frappe.get_doc(inv_dict)
			d.insert(set_name=inv_dict["name"], ignore_permissions=True)
			frappe.db.sql("UPDATE `tabPOS Invoice` SET `owner` = %s WHERE `name` = %s", (self.cashier_1, d.name))
			d.owner = self.cashier_1
			d.submit()
			frappe.db.commit()
		finally:
			frappe.flags.is_syncing = False
			frappe.flags.skip_pos_auto_consolidation = False

		# Subcase A: Payload mismatch (different grand_total / qty) -> Stage2DocumentConflictError
		conflicting_payload = dict(inv_dict)
		conflicting_payload["grand_total"] = 999.0
		conflicting_payload["items"] = [{"item_code": self.item_a, "qty": 9, "rate": 111.0, "warehouse": WAREHOUSE_A}]
		eid_a = self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_1, doc_dict=conflicting_payload,
		)
		frappe.db.commit()

		with self.assertRaises(Stage2DocumentConflictError):
			self._claim_and_process_one(worker_label="T14_PAY")
		# Anchor MUST NOT be created!
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Invoice", inv_dict["name"]),))[0][0],
			0,
		)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_a, "status"), "STAGE2_PROCESSING")

		# Subcase B: Branch ownership conflict (Branch 2 event claiming Branch 1's existing invoice)
		eid_b = self._enqueue_inbox(
			branch_id=self.branch_2, branch_seq_id=1, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_2, doc_dict=inv_dict,
		)
		frappe.db.commit()

		with self.assertRaises(Stage2DocumentConflictError) as ctx_br:
			self._claim_and_process_one(branch_id=self.branch_2, worker_label="T14_BR")
		self.assertEqual(ctx_br.exception.error_code, "BRANCH_OWNERSHIP_CONFLICT")
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Invoice", inv_dict["name"]),))[0][0],
			0,
		)

		# Subcase C: Cancelled existing document (docstatus=2) -> Stage2DocumentConflictError
		frappe.db.sql("UPDATE `tabPOS Invoice` SET `docstatus` = 2 WHERE `name` = %s", (inv_dict["name"],))
		frappe.db.commit()
		frappe.clear_document_cache("POS Invoice", inv_dict["name"])

		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_1, doc_dict=inv_dict,
		)
		frappe.db.commit()
		with self.assertRaises(Stage2DocumentConflictError) as ctx_can:
			self._claim_and_process_one(worker_label="T14_CAN")
		self.assertEqual(ctx_can.exception.error_code, "EXISTING_DOCUMENT_CANCELLED")

	# ------------------------------------------------------------------
	# Test 15: Legacy document without anchor reconciled ONLY after verification
	# ------------------------------------------------------------------
	def test_15_legacy_document_without_anchor_reconciled_only_after_verification(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)

		# Subcase A: Legacy submitted unconsolidated POS Invoice (NO L7 anchor) -> LEGACY_RECONCILED -> STAGE2_DONE
		leg_uncons = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)
		frappe.flags.is_syncing = True
		frappe.flags.skip_pos_auto_consolidation = True
		try:
			d1 = frappe.get_doc(leg_uncons)
			d1.insert(set_name=leg_uncons["name"], ignore_permissions=True)
			frappe.db.sql("UPDATE `tabPOS Invoice` SET `owner` = %s WHERE `name` = %s", (self.cashier_1, d1.name))
			d1.owner = self.cashier_1
			d1.submit()
			frappe.db.commit()
		finally:
			frappe.flags.is_syncing = False
			frappe.flags.skip_pos_auto_consolidation = False

		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=leg_uncons["name"],
			owner_user=self.cashier_1, doc_dict=leg_uncons,
		)
		frappe.db.commit()
		_, res_a = self._claim_and_process_one(worker_label="T15_A")
		self.assertEqual(res_a.outcome, "COMPLETED")
		self.assertEqual(res_a.reconciliation_mode, "LEGACY_RECONCILED")
		self.assertEqual(res_a.new_inbox_status, "STAGE2_DONE")
		a_row = frappe.db.sql(
			"SELECT stage2_done, processed FROM `jk_sync_dep_anchor` WHERE doc_key = %s",
			(make_anchor_doc_key("POS Invoice", leg_uncons["name"]),),
			as_dict=True,
		)[0]
		self.assertEqual((int(a_row["stage2_done"]), int(a_row["processed"])), (1, 0))

		# Subcase B: Legacy submitted ALREADY-CONSOLIDATED POS Invoice (NO L7 anchor) -> LEGACY_RECONCILED -> PROCESSED
		leg_cons = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)
		frappe.flags.is_syncing = True
		frappe.flags.skip_pos_auto_consolidation = True
		try:
			d2 = frappe.get_doc(leg_cons)
			d2.insert(set_name=leg_cons["name"], ignore_permissions=True)
			frappe.db.sql("UPDATE `tabPOS Invoice` SET `owner` = %s WHERE `name` = %s", (self.cashier_1, d2.name))
			d2.owner = self.cashier_1
			d2.submit()
			cons_res = consolidate_single_pos_invoice_in_tx(d2.name, preserve_owner=True)
			self._merge_logs.append(cons_res.merge_log)
			self._sales_invoices.append(cons_res.consolidated_invoice)
			frappe.db.commit()
		finally:
			frappe.flags.is_syncing = False
			frappe.flags.skip_pos_auto_consolidation = False

		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=leg_cons["name"],
			owner_user=self.cashier_1, doc_dict=leg_cons,
		)
		frappe.db.commit()
		_, res_b = self._claim_and_process_one(worker_label="T15_B")
		self.assertEqual(res_b.outcome, "COMPLETED")
		self.assertEqual(res_b.reconciliation_mode, "LEGACY_RECONCILED")
		self.assertEqual(res_b.new_inbox_status, "PROCESSED")
		self.assertEqual(res_b.consolidated_sales_invoice, cons_res.consolidated_invoice)
		b_row = frappe.db.sql(
			"SELECT stage2_done, processed FROM `jk_sync_dep_anchor` WHERE doc_key = %s",
			(make_anchor_doc_key("POS Invoice", leg_cons["name"]),),
			as_dict=True,
		)[0]
		self.assertEqual((int(b_row["stage2_done"]), int(b_row["processed"])), (1, 1))

		# Subcase C: Legacy submitted multi-warehouse POS Invoice (NO L7 anchor) -> MUST NOT reconcile!
		leg_multi = self._invoice_doc_dict(
			pos_profile=POS_PROFILE_A,
			custom_pos_opening_entry=open_name,
			items=[
				{"item_code": self.item_a, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
				{"item_code": self.item_b, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
			],
		)
		frappe.flags.is_syncing = True
		frappe.flags.skip_pos_auto_consolidation = True
		try:
			d3 = frappe.get_doc(leg_multi)
			d3.insert(set_name=leg_multi["name"], ignore_permissions=True)
			frappe.db.sql("UPDATE `tabPOS Invoice` SET `owner` = %s WHERE `name` = %s", (self.cashier_1, d3.name))
			d3.owner = self.cashier_1
			d3.submit()
			frappe.db.sql("UPDATE `tabPOS Invoice Item` SET `warehouse` = %s WHERE `name` = %s", (WAREHOUSE_B, d3.items[1].name))
			frappe.db.commit()
			frappe.clear_document_cache("POS Invoice", d3.name)
		finally:
			frappe.flags.is_syncing = False
			frappe.flags.skip_pos_auto_consolidation = False

		leg_multi["items"][1]["warehouse"] = WAREHOUSE_B
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=4, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=leg_multi["name"],
			owner_user=self.cashier_1, doc_dict=leg_multi,
		)
		frappe.db.commit()
		with self.assertRaises(MultiWarehouseNotAllowedError):
			self._claim_and_process_one(worker_label="T15_MULTI")
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Invoice", leg_multi["name"]),))[0][0],
			0,
		)

	# ------------------------------------------------------------------
	# Test 16: Stale worker cannot finalize document processing or satisfy anchor
	# ------------------------------------------------------------------
	def test_16_stale_worker_cannot_finalize_document_or_satisfy_anchor(self) -> None:
		open_dict = self._opening_doc_dict(pos_profile=POS_PROFILE_A, user=self.cashier_1)
		eid = self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=1, event_type="POS Opening",
			source_doctype="POS Opening Entry", source_docname=open_dict["name"],
			owner_user=self.cashier_1, doc_dict=open_dict, stage2_priority=10,
		)
		frappe.db.commit()

		t0 = datetime(2026, 12, 2, 12, 0, 0)
		w1 = self._new_worker("T16_STALE")
		b1 = claim_next_stage2_batch(worker_id=w1, batch_size=1, lease_ttl_seconds=10, now=t0, branch_ids=[self.branch_1])
		self.assertIsNotNone(b1)

		# Subcase A: Lease expired and reclaimed by Worker 2 before Worker 1 starts
		t_exp = t0 + timedelta(seconds=20)
		recover_expired_stage2_inbox_leases(now=t_exp, branch_ids=[self.branch_1])
		w2 = self._new_worker("T16_W2")
		b2 = claim_next_stage2_batch(worker_id=w2, batch_size=1, lease_ttl_seconds=300, now=t_exp + timedelta(seconds=1), branch_ids=[self.branch_1])
		self.assertIsNotNone(b2)

		with self.assertRaises(FencingLostError):
			process_claimed_stage2_event(
				eid,
				worker_id=w1,
				claim_token=b1.claim_token,
				expected_fence_version=b1.events[0].fence_version,
				now=t_exp + timedelta(seconds=2),
			)
		frappe.db.rollback()
		self.assertFalse(frappe.db.exists("POS Opening Entry", open_dict["name"]))
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Opening Entry", open_dict["name"]),))[0][0],
			0,
		)

		# Subcase B: Worker 2 loses fence AFTER ERPNext doc insert/submit (right before completion fence!) ->
		# strict_sync_transaction MUST roll back the ERPNext doc AND anchor atomically!
		with patch(
			"jk_sync.sync.stage2_processor.complete_claimed_event_and_satisfy_anchor_in_tx",
			side_effect=FencingLostError(1, 0, context="simulated_mid_tx_lease_expiry"),
		):
			with self.assertRaises(FencingLostError):
				process_claimed_stage2_event(
					eid,
					worker_id=w2,
					claim_token=b2.claim_token,
					expected_fence_version=b2.events[0].fence_version,
					now=t_exp + timedelta(seconds=2),
				)
		frappe.db.rollback()
		self.assertFalse(frappe.db.exists("POS Opening Entry", open_dict["name"]))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "STAGE2_PROCESSING")
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Opening Entry", open_dict["name"]),))[0][0],
			0,
		)
		release_stage2_worker_lease(w2, b2.claim_token)

	# ------------------------------------------------------------------
	# Test 17: Failure during processing leaves NO partial doc or completed Inbox
	# ------------------------------------------------------------------
	def test_17_failure_during_processing_rolls_back_doc_and_inbox(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)
		inv_dict = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)
		eid = self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_1, doc_dict=inv_dict,
		)
		frappe.db.commit()

		# Inject failure during L7/L8/L9 anchor satisfaction AFTER POS Invoice insert+submit succeeded!
		with patch(
			"jk_sync.sync.dependencies.satisfy_anchor_in_tx",
			side_effect=RuntimeError("Injected post-submit anchor failure"),
		):
			with self.assertRaises(RuntimeError):
				self._claim_and_process_one(worker_label="T17_FAIL")

		frappe.db.rollback()
		self.assertFalse(frappe.db.exists("POS Invoice", inv_dict["name"]))
		row = frappe.db.get_value(
			"Branch Sync Inbox",
			eid,
			["status", "remote_docname", "warehouses_verified"],
			as_dict=True,
		)
		self.assertEqual(row["status"], "STAGE2_PROCESSING")
		self.assertIsNone(row["remote_docname"])
		self.assertEqual(int(row["warehouses_verified"]), 0)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Invoice", inv_dict["name"]),))[0][0],
			0,
		)

	# ------------------------------------------------------------------
	# Test 18: Repeated processing attempt creates NO duplicate ERPNext docs or anchors
	# ------------------------------------------------------------------
	def test_18_repeated_processing_creates_no_duplicate_docs_or_anchors(self) -> None:
		open_name = self._seed_submitted_opening_via_stage2(seq=1)
		inv_dict = self._invoice_doc_dict(pos_profile=POS_PROFILE_A, custom_pos_opening_entry=open_name)

		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=2, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_1, doc_dict=inv_dict,
		)
		self._enqueue_inbox(
			branch_id=self.branch_1, branch_seq_id=3, event_type="POS Invoice",
			source_doctype="POS Invoice", source_docname=inv_dict["name"],
			owner_user=self.cashier_1, doc_dict=inv_dict,
		)
		frappe.db.commit()

		_, r1 = self._claim_and_process_one(worker_label="T18_1")
		_, r2 = self._claim_and_process_one(worker_label="T18_2")

		self.assertEqual(r1.outcome, "COMPLETED")
		self.assertEqual(r1.reconciliation_mode, "CREATED")
		self.assertEqual(r2.outcome, "COMPLETED")
		self.assertEqual(r2.reconciliation_mode, "IDEMPOTENT_SUBMITTED")

		self.assertEqual(frappe.db.count("POS Invoice", {"name": inv_dict["name"]}), 1)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Invoice", inv_dict["name"]),))[0][0],
			1,
		)
