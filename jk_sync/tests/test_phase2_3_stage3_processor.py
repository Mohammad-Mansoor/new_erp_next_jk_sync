"""Phase 2.3 (Step 2) — Real-MariaDB tests for Fenced Stage 3 1:1 POS Invoice Consolidation
Processor, Idempotent Reconciliation, Unknown-Commit Handling, and Multi-Connection Concurrency.

All tests execute on ``development.localhost`` using uniquely named disposable fixtures
(warehouses, POS profiles, stock & service items, stock receipt entries, restricted cashiers,
POS Opening/Invoice/Closing entries, Inbox rows, Stage 3 lanes, and dependency rows) and clean
up 100% of created records in ``tearDown()``. Feature flags remain ``is_cloud=0`` and
``sync_v2_enabled=0`` throughout.
"""

from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt

from jk_sync.db.schema import EPOCH_TIMESTAMP
from jk_sync.db.tx import (
	STAGE3_TIMEOUTS,
	FencingLostError,
	strict_sync_transaction,
)
from jk_sync.sync.consolidation import consolidate_single_pos_invoice_in_tx
from jk_sync.sync.dependencies import (
	drain_dependency_recompute_batch,
	make_anchor_doc_key,
	mark_anchor_dead_letter_in_tx,
	process_dlq_propagation_batch,
)
from jk_sync.sync.stage2 import claim_next_stage2_batch
from jk_sync.sync.stage2_processor import process_claimed_stage2_event
from jk_sync.sync.stage3 import (
	claim_next_stage3_event,
	ensure_stage3_group_row,
	make_stage3_group_key,
	recover_expired_stage3_leases,
)
from jk_sync.sync.stage3_processor import (
	Stage3PermanentError,
	process_claimed_stage3_event,
	reconcile_stage3_unknown_commit,
)

COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
PARENT_WAREHOUSE = "All Warehouses - JK"


class TestPhase23Stage3Processor(FrappeTestCase):
	"""Real-MariaDB tests for Phase 2.3 Step 2 (Stage 3 1:1 POS Invoice consolidation)."""

	def setUp(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.db.rollback()

		self.tag = uuid.uuid4().hex[:8].upper()
		self.branch_1 = f"BR_S3P_1_{self.tag}"
		self.branch_2 = f"BR_S3P_2_{self.tag}"
		self.cashier_1 = f"s3p_cashier1_{self.tag.lower()}@example.com"
		self.item_stock = f"_Test_S3P_Stk_{self.tag}"
		self.item_service = f"_Test_S3P_Svc_{self.tag}"

		self._branches: list[str] = [self.branch_1, self.branch_2]
		self._users: list[str] = []
		self._items: list[str] = []
		self._warehouses: list[str] = []
		self._pos_profiles: list[str] = []
		self._stock_entries: list[str] = []
		self._openings: list[str] = []
		self._pos_invoices: list[str] = []
		self._closings: list[str] = []
		self._merge_logs: list[str] = []
		self._sales_invoices: list[str] = []
		self._inbox_ids: list[str] = []
		self._group_keys: list[str] = []
		self._anchor_keys: list[str] = []
		self._dlq_roots: list[tuple[str, str]] = []
		self._worker_ids: list[str] = []

		self._create_disposable_item(self.item_stock, is_stock_item=1)
		self._create_disposable_item(self.item_service, is_stock_item=0)
		self._create_disposable_user(self.cashier_1, self.branch_1)

		now = frappe.utils.now_datetime()
		for br in self._branches:
			frappe.db.sql(
				"""
				INSERT IGNORE INTO `jk_sync_branch_fairness`
					(`branch_id`, `last_dispatched_at`, `updated_at`)
				VALUES (%s, %s, %s)
				""",
				(br, EPOCH_TIMESTAMP, now),
			)
			frappe.db.sql(
				"""
				INSERT IGNORE INTO `jk_sync_branch_cursor`
					(`branch_id`, `last_seq`, `min_retained_seq`, `updated_at`)
				VALUES (%s, 0, 0, %s)
				""",
				(br, now),
			)
		frappe.db.commit()

	def tearDown(self) -> None:
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.set_user("Administrator")

		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		else:
			frappe.db.rollback()

		# Discover all merge logs & sales invoices created for our disposable POS Invoices
		if self._pos_invoices:
			for (ml_name,) in frappe.db.sql(
				"""
				SELECT DISTINCT `parent`
				FROM `tabPOS Invoice Reference`
				WHERE `pos_invoice` IN %s AND `parenttype` = 'POS Invoice Merge Log'
				""",
				(tuple(self._pos_invoices),),
			):
				if ml_name and ml_name not in self._merge_logs:
					self._merge_logs.append(ml_name)

			for (si_name,) in frappe.db.sql(
				"""
				SELECT DISTINCT `parent`
				FROM `tabSales Invoice Item`
				WHERE `pos_invoice` IN %s
				""",
				(tuple(self._pos_invoices),),
			):
				if si_name and si_name not in self._sales_invoices:
					self._sales_invoices.append(si_name)

			for (ci_name,) in frappe.db.sql(
				"SELECT DISTINCT `consolidated_invoice` FROM `tabPOS Invoice` WHERE `name` IN %s AND `consolidated_invoice` IS NOT NULL AND `consolidated_invoice` != ''",
				(tuple(self._pos_invoices),),
			):
				if ci_name and ci_name not in self._sales_invoices:
					self._sales_invoices.append(ci_name)

		for ml_name in list(self._merge_logs):
			ml_vals = frappe.db.get_value(
				"POS Invoice Merge Log",
				ml_name,
				["consolidated_invoice", "consolidated_credit_note"],
				as_dict=True,
			)
			if ml_vals:
				for si_name in (ml_vals.consolidated_invoice, ml_vals.consolidated_credit_note):
					if si_name and si_name not in self._sales_invoices:
						self._sales_invoices.append(si_name)

		all_vouchers = list(
			set(
				self._sales_invoices
				+ self._pos_invoices
				+ self._stock_entries
				+ self._closings
				+ self._openings
				+ self._merge_logs
			)
		)
		if all_vouchers:
			for ledger_tbl in ("tabGL Entry", "tabStock Ledger Entry", "tabPayment Ledger Entry"):
				frappe.db.sql(f"DELETE FROM `{ledger_tbl}` WHERE `voucher_no` IN %s", (tuple(all_vouchers),))
			frappe.db.sql("DELETE FROM `tabRepost Item Valuation` WHERE `voucher_no` IN %s", (tuple(all_vouchers),))

		if self._sales_invoices:
			for child in (
				"tabSales Invoice Item",
				"tabSales Invoice Payment",
				"tabSales Taxes and Charges",
				"tabPayment Schedule",
				"tabPacked Item",
			):
				frappe.db.sql(f"DELETE FROM `{child}` WHERE `parent` IN %s", (tuple(self._sales_invoices),))
			frappe.db.sql("DELETE FROM `tabSales Invoice` WHERE `name` IN %s", (tuple(self._sales_invoices),))

		if self._merge_logs:
			frappe.db.sql("DELETE FROM `tabPOS Invoice Reference` WHERE `parent` IN %s", (tuple(self._merge_logs),))
			frappe.db.sql("DELETE FROM `tabPOS Invoice Merge Log` WHERE `name` IN %s", (tuple(self._merge_logs),))

		if self._closings:
			for child in ("tabPOS Invoice Reference", "tabPOS Closing Entry Detail", "tabPOS Closing Entry Taxes"):
				frappe.db.sql(f"DELETE FROM `{child}` WHERE `parent` IN %s", (tuple(self._closings),))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry` WHERE `name` IN %s", (tuple(self._closings),))

		if self._pos_invoices:
			for child in (
				"tabPOS Invoice Item",
				"tabSales Invoice Payment",
				"tabSales Taxes and Charges",
				"tabPacked Item",
			):
				frappe.db.sql(f"DELETE FROM `{child}` WHERE `parent` IN %s", (tuple(self._pos_invoices),))
			frappe.db.sql("DELETE FROM `tabPOS Invoice` WHERE `name` IN %s", (tuple(self._pos_invoices),))

		if self._openings:
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry Detail` WHERE `parent` IN %s", (tuple(self._openings),))
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry` WHERE `name` IN %s", (tuple(self._openings),))

		if self._stock_entries:
			frappe.db.sql("DELETE FROM `tabStock Entry Detail` WHERE `parent` IN %s", (tuple(self._stock_entries),))
			frappe.db.sql("DELETE FROM `tabStock Entry` WHERE `name` IN %s", (tuple(self._stock_entries),))

		if self._items:
			frappe.db.sql("DELETE FROM `tabBin` WHERE `item_code` IN %s", (tuple(self._items),))
		if self._warehouses:
			frappe.db.sql("DELETE FROM `tabBin` WHERE `warehouse` IN %s", (tuple(self._warehouses),))

		# Sync V2 tables
		if self._worker_ids:
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` IN %s", (tuple(self._worker_ids),))
		if self._branches:
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` IN %s", (tuple(self._branches),))
		if self._inbox_ids:
			frappe.db.sql("DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` IN %s", (tuple(self._inbox_ids),))
			frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `event_id` IN %s", (tuple(self._inbox_ids),))
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s", (tuple(self._inbox_ids),))
		for r_dt, r_dn in self._dlq_roots:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = %s AND `root_docname` = %s",
				(r_dt, r_dn),
			)
		if self._anchor_keys:
			frappe.db.sql("DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` IN %s", (tuple(self._anchor_keys),))
		if self._group_keys:
			frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE `group_key` IN %s", (tuple(self._group_keys),))
		if self._branches:
			frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE `branch_id` IN %s", (tuple(self._branches),))
			frappe.db.sql("DELETE FROM `jk_sync_branch_fairness` WHERE `branch_id` IN %s", (tuple(self._branches),))
			frappe.db.sql("DELETE FROM `jk_sync_branch_cursor` WHERE `branch_id` IN %s", (tuple(self._branches),))

		# Master fixtures
		from frappe.utils.nestedset import rebuild_tree

		for pp in self._pos_profiles:
			if frappe.db.exists("POS Profile", pp):
				frappe.db.sql("DELETE FROM `tabPOS Profile User` WHERE `parent` = %s", (pp,))
				frappe.db.sql("DELETE FROM `tabPOS Payment Method` WHERE `parent` = %s", (pp,))
				frappe.db.sql("DELETE FROM `tabPOS Profile` WHERE `name` = %s", (pp,))
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		deleted_any_wh = False
		try:
			for wh in reversed(self._warehouses):
				if wh == PARENT_WAREHOUSE:
					continue
				if frappe.db.exists("Warehouse", wh):
					frappe.delete_doc(
						"Warehouse",
						wh,
						force=True,
						ignore_permissions=True,
						delete_permanently=True,
					)
					deleted_any_wh = True
			if deleted_any_wh:
				rebuild_tree("Warehouse", "parent_warehouse")
		finally:
			frappe.flags.is_syncing = prev_sync
		for item_code in self._items:
			if frappe.db.exists("Item", item_code):
				frappe.db.sql("DELETE FROM `tabUOM Conversion Detail` WHERE `parent` = %s", (item_code,))
				frappe.db.sql("DELETE FROM `tabItem Default` WHERE `parent` = %s", (item_code,))
				frappe.db.sql("DELETE FROM `tabItem` WHERE `name` = %s", (item_code,))
		for email in self._users:
			if email in ("Administrator", "Guest"):
				continue
			if frappe.db.exists("User", email):
				frappe.delete_doc(
					"User",
					email,
					force=True,
					ignore_permissions=True,
					delete_permanently=True,
				)
		deleted_subjects = tuple(
			[f"Warehouse {wh}" for wh in self._warehouses]
			+ [f"User {email}" for email in self._users]
			+ [f"Notification Settings {email}" for email in self._users]
		)
		if deleted_subjects:
			frappe.db.sql(
				"DELETE FROM `tabComment` WHERE `comment_type` = 'Deleted' AND `subject` IN %s",
				(deleted_subjects,),
			)
		deleted_names = tuple(set(self._warehouses + self._users))
		if deleted_names:
			frappe.db.sql("DELETE FROM `tabDeleted Document` WHERE `deleted_name` IN %s", (deleted_names,))

		frappe.db.commit()

	# ------------------------------------------------------------------
	# Fixture Helpers
	# ------------------------------------------------------------------

	def _create_disposable_item(self, item_code: str, *, is_stock_item: int) -> None:
		if not frappe.db.exists("Item", item_code):
			prev_sync = getattr(frappe.flags, "is_syncing", False)
			frappe.flags.is_syncing = True
			try:
				doc = frappe.get_doc(
					{
						"doctype": "Item",
						"item_code": item_code,
						"item_name": item_code,
						"item_group": "All Item Groups",
						"stock_uom": "Nos",
						"is_stock_item": is_stock_item,
						"standard_rate": 100.0,
					}
				)
				doc.insert(ignore_permissions=True)
			finally:
				frappe.flags.is_syncing = prev_sync
			self._items.append(item_code)

	def _create_disposable_user(self, email: str, branch_id: str) -> None:
		if not frappe.db.exists("User", email):
			u = frappe.get_doc(
				{
					"doctype": "User",
					"email": email,
					"first_name": "S3P",
					"last_name": self.tag,
					"enabled": 1,
					"send_welcome_email": 0,
					"branch_id": branch_id,
					"roles": [{"role": "Sales User"}],
				}
			)
			u.flags.ignore_links = True
			u.insert(ignore_permissions=True)
			self._users.append(email)

	def _create_disposable_warehouse(self, suffix: str) -> str:
		wh_label = f"_Test_S3P_WH_{suffix}_{self.tag}"
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			wh = frappe.get_doc(
				{
					"doctype": "Warehouse",
					"warehouse_name": wh_label,
					"parent_warehouse": PARENT_WAREHOUSE,
					"company": COMPANY,
					"is_group": 0,
				}
			)
			wh.insert(ignore_permissions=True)
		finally:
			frappe.flags.is_syncing = prev_sync
		self._warehouses.append(wh.name)
		self._group_keys.append(make_stage3_group_key(wh.name, self.branch_1))
		return wh.name

	def _create_disposable_pos_profile(self, suffix: str, warehouse: str) -> str:
		pp_name = f"_Test_S3P_PP_{suffix}_{self.tag}"
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			pp = frappe.get_doc(
				{
					"doctype": "POS Profile",
					"name": pp_name,
					"__newname": pp_name,
					"company": COMPANY,
					"warehouse": warehouse,
					"currency": frappe.get_cached_value("Company", COMPANY, "default_currency") or "AFN",
					"write_off_account": frappe.get_cached_value("Company", COMPANY, "write_off_account"),
					"write_off_cost_center": frappe.get_cached_value("Company", COMPANY, "cost_center"),
					"payments": [{"mode_of_payment": "Cash", "default": 1}],
				}
			)
			pp.insert(ignore_permissions=True)
		finally:
			frappe.flags.is_syncing = prev_sync
		self._pos_profiles.append(pp.name)
		return pp.name

	def _seed_stock_in_warehouse(
		self,
		warehouse: str,
		item_code: str,
		qty: float = 20.0,
		rate: float = 60.0,
		posting_date: str = "2026-10-15",
	) -> str:
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			se = frappe.get_doc(
				{
					"doctype": "Stock Entry",
					"stock_entry_type": "Material Receipt",
					"company": COMPANY,
					"set_posting_time": 1,
					"posting_date": posting_date,
					"posting_time": "08:00:00",
					"items": [
						{
							"item_code": item_code,
							"t_warehouse": warehouse,
							"qty": qty,
							"basic_rate": rate,
						}
					],
				}
			)
			se.insert(ignore_permissions=True)
			se.submit()
		finally:
			frappe.flags.is_syncing = prev_sync
		self._stock_entries.append(se.name)
		return se.name

	def _create_open_pos_opening_entry(self, pos_profile: str, user: str) -> str:
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			poe = frappe.get_doc(
				{
					"doctype": "POS Opening Entry",
					"company": COMPANY,
					"pos_profile": pos_profile,
					"user": user,
					"period_start_date": "2026-10-20 08:00:00",
					"posting_date": "2026-10-20",
					"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0.0}],
				}
			)
			poe.insert(ignore_permissions=True)
			poe.submit()
		finally:
			frappe.flags.is_syncing = prev_sync
		self._openings.append(poe.name)
		return poe.name

	def _create_submitted_pos_invoice(
		self,
		*,
		pos_profile: str,
		warehouse: str | None,
		item_code: str,
		opening_name: str,
		qty: float = 1.0,
		rate: float = 100.0,
		posting_date: str = "2026-10-20",
		posting_time: str = "10:15:30",
		is_return: int = 0,
		return_against: str | None = None,
		owner: str | None = None,
		submit: bool = True,
	) -> str:
		prev_skip = getattr(frappe.flags, "skip_pos_auto_consolidation", False)
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.skip_pos_auto_consolidation = True
		frappe.flags.is_syncing = True
		try:
			item_row: dict[str, Any] = {
				"item_code": item_code,
				"qty": -abs(qty) if is_return else abs(qty),
				"rate": rate,
			}
			if warehouse:
				item_row["warehouse"] = warehouse

			inv = frappe.get_doc(
				{
					"doctype": "POS Invoice",
					"company": COMPANY,
					"customer": CUSTOMER,
					"pos_profile": pos_profile,
					"is_pos": 1,
					"is_return": is_return,
					"return_against": return_against,
					"set_posting_time": 1,
					"posting_date": posting_date,
					"posting_time": posting_time,
					"custom_pos_opening_entry": opening_name,
					"items": [item_row],
				}
			)
			inv.set_missing_values()
			inv.calculate_taxes_and_totals()
			target_total = flt(inv.rounded_total or inv.grand_total)
			inv.set("payments", [])
			inv.paid_amount = 0
			inv.append("payments", {"mode_of_payment": "Cash", "amount": target_total})
			inv.paid_amount = target_total
			inv.insert(ignore_permissions=True)
			if submit:
				inv.submit()
			if owner and owner != inv.owner:
				frappe.db.sql("UPDATE `tabPOS Invoice` SET `owner` = %s WHERE `name` = %s", (owner, inv.name))
				frappe.clear_document_cache("POS Invoice", inv.name)
		finally:
			frappe.flags.skip_pos_auto_consolidation = prev_skip
			frappe.flags.is_syncing = prev_sync
		self._pos_invoices.append(inv.name)
		self._anchor_keys.append(make_anchor_doc_key("POS Invoice", inv.name))
		self._dlq_roots.append(("POS Invoice", inv.name))
		return inv.name

	def _insert_inbox_row(
		self,
		*,
		branch_id: str | None = None,
		branch_seq_id: int = 1,
		event_type: str = "POS Invoice",
		status: str = "STAGE2_DONE",
		source_doctype: str = "POS Invoice",
		source_docname: str,
		owner_user: str | None = None,
		authoritative_warehouse: str | None = None,
		stage3_group_key: str | None = None,
		warehouses_verified: int = 1,
		unmet_stage2_deps: int = 0,
		unmet_stage3_deps: int = 0,
		posting_datetime: datetime | None = None,
		merge_log_posting_date: str | None = "2026-10-20",
		merge_log_posting_time: str | None = "10:15:30",
		payload_dict: dict[str, Any] | None = None,
		fence_version: int = 1,
	) -> str:
		eid = f"EVT-S3P-{self.tag}-{uuid.uuid4().hex[:8]}"
		br = branch_id or self.branch_1
		pdt = posting_datetime or datetime(2026, 10, 20, 10, 15, 30)
		now = frappe.utils.now_datetime()
		payload_json = (
			json.dumps(payload_dict)
			if payload_dict is not None
			else json.dumps({"doc": {"doctype": source_doctype, "name": source_docname}})
		)
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox` (
				`name`, `event_id`, `branch_id`, `branch_seq_id`, `event_type`, `status`,
				`source_doctype`, `source_docname`, `owner_user`, `stage2_priority`,
				`unmet_stage2_deps`, `unmet_stage3_deps`, `posting_datetime`,
				`merge_log_posting_date`, `merge_log_posting_time`,
				`authoritative_warehouse`, `stage3_group_key`, `warehouses_verified`,
				`fence_version`, `retry_count`,
				`payload`, `creation`, `modified`, `owner`, `modified_by`, `docstatus`, `idx`
			)
			VALUES (
				%s, %s, %s, %s, %s, %s,
				%s, %s, %s, 20,
				%s, %s, %s,
				%s, %s,
				%s, %s, %s,
				%s, 0,
				%s, %s, %s, 'Administrator', 'Administrator', 0, 0
			)
			""",
			(
				eid, eid, br, branch_seq_id, event_type, status,
				source_doctype, source_docname, owner_user or self.cashier_1,
				unmet_stage2_deps, unmet_stage3_deps, pdt,
				merge_log_posting_date, merge_log_posting_time,
				authoritative_warehouse, stage3_group_key, warehouses_verified,
				fence_version,
				payload_json, now, now,
			),
		)
		self._inbox_ids.append(eid)
		self._anchor_keys.append(make_anchor_doc_key(source_doctype, source_docname))
		self._dlq_roots.append((source_doctype, source_docname))
		return eid

	def _fetch_group_row(self, group_key: str) -> dict[str, Any] | None:
		rows = frappe.db.sql(
			"SELECT * FROM `jk_sync_stage3_group` WHERE `group_key` = %s",
			(group_key,),
			as_dict=True,
		)
		return dict(rows[0]) if rows else None

	# ------------------------------------------------------------------
	# Tests 01–09: Core Consolidation, Reconciliation, Rollback, Unknown-Commit
	# ------------------------------------------------------------------

	def test_01_stock_pos_invoice_1to1_consolidation_accounting_b1_b2_owner_and_anchor(self) -> None:
		wh = self._create_disposable_warehouse("STK01")
		pp = self._create_disposable_pos_profile("STK01", wh)
		self._seed_stock_in_warehouse(wh, self.item_stock, qty=10, rate=60.0)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)
		inv_name = self._create_submitted_pos_invoice(
			pos_profile=pp,
			warehouse=wh,
			item_code=self.item_stock,
			opening_name=opening,
			qty=2,
			rate=100.0,
			posting_date="2026-10-18",
			posting_time="09:42:11",
			owner=self.cashier_1,
		)
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=inv_name,
			owner_user=self.cashier_1,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			merge_log_posting_date="2026-10-18",
			merge_log_posting_time="09:42:11",
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		claimed = claim_next_stage3_event(
			worker_id=f"s3p-01-{self.tag}",
			now=t0,
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claimed)

		res = process_claimed_stage3_event(
			claimed.group_key,
			claimed.event_id,
			worker_id=claimed.worker_id,
			claim_token=claimed.claim_token,
			expected_group_fence_version=claimed.group_fence_version,
			expected_event_fence_version=claimed.event_fence_version,
			now=t0 + timedelta(seconds=2),
		)

		self.assertEqual(res.outcome, "COMPLETED")
		self.assertEqual(res.reconciliation_mode, "CONSOLIDATED")
		self.assertEqual(res.pos_invoice, inv_name)
		self.assertTrue(res.consolidated_sales_invoice)
		self.assertTrue(res.merge_log)
		self.assertEqual(res.new_inbox_status, "PROCESSED")
		self.assertEqual(res.new_group_status, "IDLE")
		self.assertEqual(res.new_group_fence_version, claimed.group_fence_version + 1)
		self.assertEqual(res.new_event_fence_version, claimed.event_fence_version + 1)
		self.assertEqual(res.anchor_satisfied, make_anchor_doc_key("POS Invoice", inv_name))

		frappe.db.rollback()
		# Verify Sales Invoice, Merge Log (Accounting B1 & B2 + cashier owner), GL, SLE, PLE
		si = frappe.db.get_value(
			"Sales Invoice",
			res.consolidated_sales_invoice,
			["docstatus", "company", "posting_date", "posting_time", "owner"],
			as_dict=True,
		)
		self.assertEqual(int(si["docstatus"]), 1)
		self.assertEqual(si["company"], COMPANY)
		self.assertEqual(str(si["posting_date"]), "2026-10-18")
		self.assertEqual(si["owner"], self.cashier_1)

		ml = frappe.db.get_value(
			"POS Invoice Merge Log",
			res.merge_log,
			["docstatus", "company", "posting_date", "posting_time", "owner"],
			as_dict=True,
		)
		self.assertEqual(int(ml["docstatus"]), 1)
		self.assertEqual(ml["company"], COMPANY)
		self.assertEqual(str(ml["posting_date"]), "2026-10-18")
		self.assertEqual(ml["owner"], self.cashier_1)

		gle_cnt = frappe.db.count("GL Entry", {"voucher_no": res.consolidated_sales_invoice})
		sle_cnt = frappe.db.count("Stock Ledger Entry", {"voucher_no": res.consolidated_sales_invoice})
		self.assertGreater(gle_cnt, 0)
		self.assertGreater(sle_cnt, 0)

		# Verify Inbox, L5 lane, and L7 anchor processed=1
		inbox = frappe.db.get_value(
			"Branch Sync Inbox",
			eid,
			["status", "consolidated_sales_invoice", "locked_by", "claim_token"],
			as_dict=True,
		)
		self.assertEqual(inbox["status"], "PROCESSED")
		self.assertEqual(inbox["consolidated_sales_invoice"], res.consolidated_sales_invoice)
		self.assertIsNone(inbox["locked_by"])
		self.assertIsNone(inbox["claim_token"])
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

		anchor = frappe.db.sql(
			"SELECT `stage2_done`, `processed` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
			(make_anchor_doc_key("POS Invoice", inv_name),),
			as_dict=True,
		)
		self.assertEqual((int(anchor[0]["stage2_done"]), int(anchor[0]["processed"])), (1, 1))

	def test_02_service_only_pos_invoice_non_stock_lane_consolidates_with_zero_sle(self) -> None:
		wh = self._create_disposable_warehouse("SVC02")
		pp = self._create_disposable_pos_profile("SVC02", wh)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)
		inv_name = self._create_submitted_pos_invoice(
			pos_profile=pp,
			warehouse=None,
			item_code=self.item_service,
			opening_name=opening,
			qty=1,
			rate=150.0,
			owner=self.cashier_1,
		)
		ns_key = make_stage3_group_key(None, self.branch_1)
		self._group_keys.append(ns_key)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=ns_key, authoritative_warehouse=None, branch_id=self.branch_1)

		self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=inv_name,
			owner_user=self.cashier_1,
			authoritative_warehouse=None,
			stage3_group_key=ns_key,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		claimed = claim_next_stage3_event(
			worker_id=f"s3p-02-{self.tag}",
			now=t0,
			group_keys=[ns_key],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claimed)

		res = process_claimed_stage3_event(
			claimed.group_key,
			claimed.event_id,
			worker_id=claimed.worker_id,
			claim_token=claimed.claim_token,
			expected_group_fence_version=claimed.group_fence_version,
			expected_event_fence_version=claimed.event_fence_version,
			now=t0 + timedelta(seconds=1),
		)
		self.assertEqual(res.outcome, "COMPLETED")
		self.assertEqual(res.reconciliation_mode, "CONSOLIDATED")
		self.assertGreater(frappe.db.count("GL Entry", {"voucher_no": res.consolidated_sales_invoice}), 0)
		self.assertEqual(frappe.db.count("Stock Ledger Entry", {"voucher_no": res.consolidated_sales_invoice}), 0)

	def test_03_linked_return_defers_until_original_consolidates_then_creates_credit_note(self) -> None:
		wh = self._create_disposable_warehouse("RET03")
		pp = self._create_disposable_pos_profile("RET03", wh)
		self._seed_stock_in_warehouse(wh, self.item_stock, qty=10, rate=50.0)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)

		orig_name = self._create_submitted_pos_invoice(
			pos_profile=pp,
			warehouse=wh,
			item_code=self.item_stock,
			opening_name=opening,
			qty=2,
			rate=100.0,
			posting_date="2026-10-20",
			posting_time="10:00:00",
			owner=self.cashier_1,
		)
		ret_name = self._create_submitted_pos_invoice(
			pos_profile=pp,
			warehouse=wh,
			item_code=self.item_stock,
			opening_name=opening,
			qty=1,
			rate=100.0,
			posting_date="2026-10-20",
			posting_time="11:00:00",
			is_return=1,
			return_against=orig_name,
			owner=self.cashier_1,
		)
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		eid_orig = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=orig_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 10, 0, 0),
			merge_log_posting_date="2026-10-20",
			merge_log_posting_time="10:00:00",
		)
		eid_ret = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			source_docname=ret_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 9, 0, 0),
			merge_log_posting_date="2026-10-20",
			merge_log_posting_time="11:00:00",
			unmet_stage3_deps=0,  # stale 0 -> Phase A catches unmet L8 STAGE3 dep
		)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
			)
			VALUES (%s, %s, 'POS Invoice', %s, 'PROCESSED', 'STAGE3', 0, NULL, %s)
			""",
			(eid_ret, self.branch_1, orig_name, t0),
		)
		frappe.db.commit()

		# 1. Return claims first -> Phase A defers to STAGE2_DONE (unmet_stage3_deps=1) and releases L5
		c1 = claim_next_stage3_event(
			worker_id=f"s3p-03-1-{self.tag}", now=t0, group_keys=[gkey], recover_missing_lanes=False
		)
		self.assertEqual(c1.event_id, eid_ret)
		r1 = process_claimed_stage3_event(
			c1.group_key,
			c1.event_id,
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			now=t0 + timedelta(seconds=1),
		)
		self.assertEqual(r1.outcome, "DEFERRED")
		self.assertEqual(r1.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(r1.new_group_status, "IDLE")

		# 2. Original now claims & consolidates -> satisfies L7 PROCESSED & enqueues L9 recompute for return
		c2 = claim_next_stage3_event(
			worker_id=f"s3p-03-2-{self.tag}",
			now=t0 + timedelta(seconds=2),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertEqual(c2.event_id, eid_orig)
		r2 = process_claimed_stage3_event(
			c2.group_key,
			c2.event_id,
			worker_id=c2.worker_id,
			claim_token=c2.claim_token,
			expected_group_fence_version=c2.group_fence_version,
			expected_event_fence_version=c2.event_fence_version,
			now=t0 + timedelta(seconds=3),
		)
		self.assertEqual(r2.outcome, "COMPLETED")
		self.assertIn(eid_ret, r2.enqueued_recompute_events)

		drain_dependency_recompute_batch(now=t0 + timedelta(seconds=4), limit=50)

		# 3. Return is now unblocked -> claims & consolidates into Credit Note
		c3 = claim_next_stage3_event(
			worker_id=f"s3p-03-3-{self.tag}",
			now=t0 + timedelta(seconds=5),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertEqual(c3.event_id, eid_ret)
		r3 = process_claimed_stage3_event(
			c3.group_key,
			c3.event_id,
			worker_id=c3.worker_id,
			claim_token=c3.claim_token,
			expected_group_fence_version=c3.group_fence_version,
			expected_event_fence_version=c3.event_fence_version,
			now=t0 + timedelta(seconds=6),
		)
		self.assertEqual(r3.outcome, "COMPLETED")
		self.assertEqual(int(frappe.db.get_value("Sales Invoice", r3.consolidated_sales_invoice, "is_return")), 1)

	def test_04_runtime_missing_original_consolidation_registers_l8_and_defers(self) -> None:
		wh = self._create_disposable_warehouse("RT04")
		pp = self._create_disposable_pos_profile("RT04", wh)
		self._seed_stock_in_warehouse(wh, self.item_stock, qty=10, rate=50.0)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)

		orig_name = self._create_submitted_pos_invoice(
			pos_profile=pp, warehouse=wh, item_code=self.item_stock, opening_name=opening, qty=2, rate=100.0
		)
		ret_name = self._create_submitted_pos_invoice(
			pos_profile=pp,
			warehouse=wh,
			item_code=self.item_stock,
			opening_name=opening,
			qty=1,
			rate=100.0,
			is_return=1,
			return_against=orig_name,
		)
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		# Deliberately NO pre-existing L8 edge -> Phase B discovers unconsolidated original at runtime
		eid_ret = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=ret_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		c1 = claim_next_stage3_event(
			worker_id=f"s3p-04-{self.tag}", now=t0, group_keys=[gkey], recover_missing_lanes=False
		)
		res = process_claimed_stage3_event(
			c1.group_key,
			c1.event_id,
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			now=t0 + timedelta(seconds=1),
		)
		self.assertEqual(res.outcome, "DEFERRED")
		self.assertEqual(res.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(res.new_group_status, "IDLE")

		frappe.db.rollback()
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid_ret, "unmet_stage3_deps")), 1)
		edge_cnt = int(
			frappe.db.sql(
				"""
				SELECT COUNT(*) FROM `jk_sync_dependency`
				WHERE `event_id` = %s AND `depends_on_name` = %s
					AND `required_stage` = 'PROCESSED' AND `applies_to_stage` = 'STAGE3'
				""",
				(eid_ret, orig_name),
			)[0][0]
		)
		self.assertEqual(edge_cnt, 1)

	def test_05_idempotent_reconciliation_when_pos_invoice_already_consolidated(self) -> None:
		wh = self._create_disposable_warehouse("IDEMP05")
		pp = self._create_disposable_pos_profile("IDEMP05", wh)
		self._seed_stock_in_warehouse(wh, self.item_stock, qty=10, rate=50.0)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)
		inv_name = self._create_submitted_pos_invoice(
			pos_profile=pp, warehouse=wh, item_code=self.item_stock, opening_name=opening, qty=1, rate=100.0
		)
		# Pre-consolidate POS Invoice directly (simulating legacy/prior consolidation)
		pre_res = consolidate_single_pos_invoice_in_tx(
			inv_name, posting_date="2026-10-20", posting_time="10:15:30", owner=self.cashier_1
		)
		frappe.db.commit()

		si_count_before = frappe.db.count("Sales Invoice")
		ml_count_before = frappe.db.count("POS Invoice Merge Log")

		gkey = make_stage3_group_key(wh, self.branch_1)
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)
		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=inv_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		c1 = claim_next_stage3_event(
			worker_id=f"s3p-05-{self.tag}", now=t0, group_keys=[gkey], recover_missing_lanes=False
		)
		res = process_claimed_stage3_event(
			c1.group_key,
			c1.event_id,
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			now=t0 + timedelta(seconds=1),
		)

		self.assertEqual(res.outcome, "COMPLETED")
		self.assertEqual(res.reconciliation_mode, "ALREADY_CONSOLIDATED")
		self.assertEqual(res.consolidated_sales_invoice, pre_res.consolidated_invoice)
		self.assertEqual(frappe.db.count("Sales Invoice"), si_count_before)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_count_before)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "PROCESSED")

	def test_06_lease_expiry_during_consolidation_rolls_back_100_percent(self) -> None:
		wh = self._create_disposable_warehouse("EXP06")
		pp = self._create_disposable_pos_profile("EXP06", wh)
		self._seed_stock_in_warehouse(wh, self.item_stock, qty=10, rate=50.0)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)
		inv_name = self._create_submitted_pos_invoice(
			pos_profile=pp, warehouse=wh, item_code=self.item_stock, opening_name=opening, qty=1, rate=100.0
		)
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)
		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=inv_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		si_before = frappe.db.count("Sales Invoice")
		ml_before = frappe.db.count("POS Invoice Merge Log")
		gle_before = frappe.db.count("GL Entry")
		sle_before = frappe.db.count("Stock Ledger Entry")

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		claimed = claim_next_stage3_event(
			worker_id=f"s3p-06-{self.tag}",
			lease_ttl_seconds=60,
			now=t0,
			group_keys=[gkey],
			recover_missing_lanes=False,
		)

		# Advancing clock: Phase A & Phase B entry are within TTL, but post-consolidation commit_ts is expired!
		timestamps = iter(
			[
				t0 + timedelta(seconds=1),   # Boundary 1 (Phase A)
				t0 + timedelta(seconds=2),   # Boundary 2 (Phase B entry)
				t0 + timedelta(seconds=65),  # Boundary 3 (post-consolidation commit_ts > lease_expires_at!)
			]
		)
		with self.assertRaises(FencingLostError):
			process_claimed_stage3_event(
				claimed.group_key,
				claimed.event_id,
				worker_id=claimed.worker_id,
				claim_token=claimed.claim_token,
				expected_group_fence_version=claimed.group_fence_version,
				expected_event_fence_version=claimed.event_fence_version,
				clock=lambda: next(timestamps),
				release_group_on_l3_fencing_loss=False,
			)

		frappe.db.rollback()
		# ZERO Sales Invoice, Merge Log, GL, SLE, POS Invoice consolidated_invoice, or L7 processed=1 leaked!
		self.assertEqual(frappe.db.count("Sales Invoice"), si_before)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_before)
		self.assertEqual(frappe.db.count("GL Entry"), gle_before)
		self.assertEqual(frappe.db.count("Stock Ledger Entry"), sle_before)
		self.assertFalse(frappe.db.get_value("POS Invoice", inv_name, "consolidated_invoice"))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "STAGE3_PROCESSING")

	def test_07_permanent_validation_errors_raise_cleanly_without_partial_writes(self) -> None:
		wh = self._create_disposable_warehouse("PERM07")
		pp = self._create_disposable_pos_profile("PERM07", wh)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)
		draft_inv = self._create_submitted_pos_invoice(
			pos_profile=pp,
			warehouse=wh,
			item_code=self.item_stock,
			opening_name=opening,
			submit=False,
		)
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=draft_inv,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		c1 = claim_next_stage3_event(
			worker_id=f"s3p-07-{self.tag}", now=t0, group_keys=[gkey], recover_missing_lanes=False
		)
		with self.assertRaises(Stage3PermanentError) as ctx:
			process_claimed_stage3_event(
				c1.group_key,
				c1.event_id,
				worker_id=c1.worker_id,
				claim_token=c1.claim_token,
				expected_group_fence_version=c1.group_fence_version,
				expected_event_fence_version=c1.event_fence_version,
				now=t0 + timedelta(seconds=1),
			)
		self.assertEqual(ctx.exception.error_code, "POS_INVOICE_NOT_SUBMITTED")
		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "STAGE3_PROCESSING")

	def test_08_unknown_commit_reconciliation_committed_rolled_back_and_fencing_lost(self) -> None:
		wh = self._create_disposable_warehouse("UNK08")
		pp = self._create_disposable_pos_profile("UNK08", wh)
		self._seed_stock_in_warehouse(wh, self.item_stock, qty=10, rate=50.0)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)
		inv_name = self._create_submitted_pos_invoice(
			pos_profile=pp, warehouse=wh, item_code=self.item_stock, opening_name=opening
		)
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)
		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=inv_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		c1 = claim_next_stage3_event(
			worker_id=f"s3p-08-{self.tag}", lease_ttl_seconds=120, now=t0, group_keys=[gkey], recover_missing_lanes=False
		)

		# Case A: Phase B rolled back and claim is still valid -> returns None
		rec_rb = reconcile_stage3_unknown_commit(
			c1.group_key,
			c1.event_id,
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			now=t0 + timedelta(seconds=5),
		)
		self.assertIsNone(rec_rb)

		# Case B: Phase B actually committed -> returns COMPLETED (UNKNOWN_COMMIT_RECONCILED)
		done = process_claimed_stage3_event(
			c1.group_key,
			c1.event_id,
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			now=t0 + timedelta(seconds=6),
		)
		rec_ok = reconcile_stage3_unknown_commit(
			c1.group_key,
			c1.event_id,
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			now=t0 + timedelta(seconds=7),
		)
		self.assertIsNotNone(rec_ok)
		self.assertEqual(rec_ok.outcome, "COMPLETED")
		self.assertEqual(rec_ok.reconciliation_mode, "UNKNOWN_COMMIT_RECONCILED")
		self.assertEqual(rec_ok.consolidated_sales_invoice, done.consolidated_sales_invoice)

		# Case C: Claim lost/expired (not PROCESSED) -> raises FencingLostError
		inv2 = self._create_submitted_pos_invoice(
			pos_profile=pp, warehouse=wh, item_code=self.item_stock, opening_name=opening
		)
		eid2 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			source_docname=inv2,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()
		c2 = claim_next_stage3_event(
			worker_id=f"s3p-08b-{self.tag}",
			lease_ttl_seconds=30,
			now=t0 + timedelta(seconds=10),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertEqual(c2.event_id, eid2)
		with self.assertRaises(FencingLostError):
			reconcile_stage3_unknown_commit(
				c2.group_key,
				c2.event_id,
				worker_id=c2.worker_id,
				claim_token=c2.claim_token,
				expected_group_fence_version=c2.group_fence_version,
				expected_event_fence_version=c2.event_fence_version,
				now=t0 + timedelta(seconds=50),  # expired
			)

	def test_09_end_to_end_stage2_to_stage3_unblocks_pos_closing_entry(self) -> None:
		"""Full cross-stage lifecycle: Stage 2 POS Invoice -> STAGE2_DONE (seeds lane) ->
		Stage 3 1:1 consolidation -> L7 PROCESSED + L9 recompute -> Stage 2 POS Closing Entry PROCESSED.
		"""
		wh = self._create_disposable_warehouse("E2E09")
		pp = self._create_disposable_pos_profile("E2E09", wh)
		self._seed_stock_in_warehouse(wh, self.item_stock, qty=10, rate=50.0)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)

		inv_name = f"ACC-PSINV-E2E09-{self.tag}"
		close_name = f"POS-CLO-E2E09-{self.tag}"
		self._pos_invoices.append(inv_name)
		self._closings.append(close_name)

		inv_payload = {
			"doctype": "POS Invoice",
			"name": inv_name,
			"company": COMPANY,
			"customer": CUSTOMER,
			"pos_profile": pp,
			"is_pos": 1,
			"is_return": 0,
			"set_posting_time": 1,
			"posting_date": "2026-10-20",
			"posting_time": "10:30:00",
			"custom_pos_opening_entry": opening,
			"items": [{"item_code": self.item_stock, "qty": 1, "rate": 100.0, "warehouse": wh}],
			"payments": [{"mode_of_payment": "Cash", "amount": 100.0}],
		}
		close_payload = {
			"doctype": "POS Closing Entry",
			"name": close_name,
			"company": COMPANY,
			"pos_profile": pp,
			"user": self.cashier_1,
			"pos_opening_entry": opening,
			"period_start_date": "2026-10-20 08:00:00",
			"period_end_date": "2026-10-20 18:00:00",
			"posting_date": "2026-10-20",
			"posting_time": "18:00:00",
			"pos_transactions": [{"pos_invoice": inv_name, "posting_date": "2026-10-20", "grand_total": 100.0, "customer": CUSTOMER}],
			"payment_reconciliation": [{"mode_of_payment": "Cash", "opening_amount": 0.0, "expected_amount": 100.0, "closing_amount": 100.0}],
		}

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		eid_inv = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="RECEIVED",
			source_doctype="POS Invoice",
			source_docname=inv_name,
			warehouses_verified=0,
			payload_dict={"doc": inv_payload},
		)
		eid_close = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="RECEIVED",
			event_type="POS Closing",
			source_doctype="POS Closing Entry",
			source_docname=close_name,
			warehouses_verified=0,
			unmet_stage2_deps=1,
			payload_dict={"doc": close_payload},
		)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
			)
			VALUES (%s, %s, 'POS Invoice', %s, 'PROCESSED', 'STAGE2', 0, NULL, %s)
			""",
			(eid_close, self.branch_1, inv_name, t0),
		)
		frappe.db.commit()

		# Step 1: Stage 2 processes POS Invoice -> STAGE2_DONE + Layer 1 seeds Stage 3 lane
		w_s2 = f"s2-e2e09-{self.tag}"
		self._worker_ids.append(w_s2)
		b1 = claim_next_stage2_batch(worker_id=w_s2, batch_size=5, branch_ids=[self.branch_1], now=t0)
		self.assertEqual([e.event_id for e in b1.events], [eid_inv])
		s2_res = process_claimed_stage2_event(
			b1.events[0].event_id,
			worker_id=b1.worker_id,
			claim_token=b1.claim_token,
			expected_fence_version=b1.events[0].fence_version,
			now=t0 + timedelta(seconds=1),
		)
		self.assertEqual(s2_res.new_inbox_status, "STAGE2_DONE")

		# Step 2: Stage 3 claims & consolidates POS Invoice -> L7 PROCESSED + L9 recompute unblocks Closing Entry!
		gkey = make_stage3_group_key(wh, self.branch_1)
		c3 = claim_next_stage3_event(
			worker_id=f"s3-e2e09-{self.tag}",
			now=t0 + timedelta(seconds=2),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertEqual(c3.event_id, eid_inv)
		s3_res = process_claimed_stage3_event(
			c3.group_key,
			c3.event_id,
			worker_id=c3.worker_id,
			claim_token=c3.claim_token,
			expected_group_fence_version=c3.group_fence_version,
			expected_event_fence_version=c3.event_fence_version,
			now=t0 + timedelta(seconds=3),
		)
		self.assertEqual(s3_res.outcome, "COMPLETED")
		self.assertIn(eid_close, s3_res.enqueued_recompute_events)

		drain_dependency_recompute_batch(now=t0 + timedelta(seconds=4), limit=50)
		frappe.db.rollback()
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid_close, "unmet_stage2_deps")), 0)

		# Step 3: Stage 2 now claims & completes POS Closing Entry -> PROCESSED!
		w_s2b = f"s2-e2e09b-{self.tag}"
		self._worker_ids.append(w_s2b)
		b2 = claim_next_stage2_batch(
			worker_id=w_s2b, batch_size=5, branch_ids=[self.branch_1], now=t0 + timedelta(seconds=5)
		)
		self.assertEqual([e.event_id for e in b2.events], [eid_close])
		close_res = process_claimed_stage2_event(
			b2.events[0].event_id,
			worker_id=b2.worker_id,
			claim_token=b2.claim_token,
			expected_fence_version=b2.events[0].fence_version,
			now=t0 + timedelta(seconds=6),
		)
		self.assertEqual(close_res.outcome, "COMPLETED")
		self.assertEqual(close_res.new_inbox_status, "PROCESSED")
		self.assertEqual(int(frappe.db.get_value("POS Closing Entry", close_name, "docstatus")), 1)

	# ------------------------------------------------------------------
	# Tests 10–12: Real Multi-Connection MariaDB Concurrency Tests
	# ------------------------------------------------------------------

	def test_10_concurrent_parallel_consolidation_across_two_warehouse_lanes(self) -> None:
		wh_a = self._create_disposable_warehouse("PARA10A")
		wh_b = self._create_disposable_warehouse("PARA10B")
		pp_a = self._create_disposable_pos_profile("PARA10A", wh_a)
		pp_b = self._create_disposable_pos_profile("PARA10B", wh_b)
		self._seed_stock_in_warehouse(wh_a, self.item_stock, qty=10, rate=50.0)
		self._seed_stock_in_warehouse(wh_b, self.item_stock, qty=10, rate=55.0)
		op_a = self._create_open_pos_opening_entry(pp_a, self.cashier_1)
		op_b = self._create_open_pos_opening_entry(pp_b, self.cashier_1)

		inv_a = self._create_submitted_pos_invoice(
			pos_profile=pp_a, warehouse=wh_a, item_code=self.item_stock, opening_name=op_a, qty=1, rate=100.0
		)
		inv_b = self._create_submitted_pos_invoice(
			pos_profile=pp_b, warehouse=wh_b, item_code=self.item_stock, opening_name=op_b, qty=2, rate=120.0
		)
		gkey_a = make_stage3_group_key(wh_a, self.branch_1)
		gkey_b = make_stage3_group_key(wh_b, self.branch_2)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey_a, authoritative_warehouse=wh_a)
		ensure_stage3_group_row(group_key=gkey_b, authoritative_warehouse=wh_b)

		self._insert_inbox_row(
			branch_id=self.branch_1, branch_seq_id=1, source_docname=inv_a, authoritative_warehouse=wh_a, stage3_group_key=gkey_a
		)
		self._insert_inbox_row(
			branch_id=self.branch_2, branch_seq_id=1, source_docname=inv_b, authoritative_warehouse=wh_b, stage3_group_key=gkey_b
		)
		frappe.db.commit()

		site = frappe.local.site
		sites_path = frappe.local.sites_path
		barrier = threading.Barrier(2)
		results: list[Any] = []
		errors: list[Exception] = []
		lock = threading.Lock()
		t0 = datetime(2026, 10, 20, 12, 0, 0)

		def _worker(gkey: str, label: str) -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				c = claim_next_stage3_event(
					worker_id=f"s3p-par-{label}-{self.tag}",
					now=t0,
					group_keys=[gkey],
					recover_missing_lanes=False,
				)
				barrier.wait(timeout=10)
				r = process_claimed_stage3_event(
					c.group_key,
					c.event_id,
					worker_id=c.worker_id,
					claim_token=c.claim_token,
					expected_group_fence_version=c.group_fence_version,
					expected_event_fence_version=c.event_fence_version,
					now=t0 + timedelta(seconds=2),
				)
				with lock:
					results.append(r)
			except Exception:
				import traceback

				with lock:
					errors.append(traceback.format_exc())
			finally:
				frappe.destroy()

		t1 = threading.Thread(target=_worker, args=(gkey_a, "A"))
		t2 = threading.Thread(target=_worker, args=(gkey_b, "B"))
		t1.start()
		t2.start()
		t1.join(timeout=30)
		t2.join(timeout=30)

		self.assertEqual(errors, [])
		self.assertEqual(len(results), 2)
		self.assertTrue(all(r.outcome == "COMPLETED" for r in results))
		frappe.db.rollback()
		self.assertEqual(self._fetch_group_row(gkey_a)["status"], "IDLE")
		self.assertEqual(self._fetch_group_row(gkey_b)["status"], "IDLE")

	def test_11_concurrent_l10_block_during_consolidation_rolls_back_and_releases_l5(self) -> None:
		"""Real two-connection race: Conn 1 runs consolidation; before commit-time fencing check,
		Conn 2 runs L10 BLOCK on the event. Conn 1 MUST roll back 100% of Sales Invoice/GL/SLE,
		raise FencingLostError, guarded-release L5 to IDLE, and preserve BLOCKED_BY_DEPENDENCY.
		"""
		wh = self._create_disposable_warehouse("L10R11")
		pp = self._create_disposable_pos_profile("L10R11", wh)
		self._seed_stock_in_warehouse(wh, self.item_stock, qty=10, rate=50.0)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)

		orig_name = f"ACC-PSINV-L10R11-ORIG-{self.tag}"
		self._anchor_keys.append(make_anchor_doc_key("POS Invoice", orig_name))
		self._dlq_roots.append(("POS Invoice", orig_name))

		inv_name = self._create_submitted_pos_invoice(
			pos_profile=pp, warehouse=wh, item_code=self.item_stock, opening_name=opening
		)
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=inv_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		# Add satisfied L8 edge on orig_name so Phase A passes READY, then Conn 2 dead-letters orig_name mid-Phase-B
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
			)
			VALUES (%s, %s, 'POS Invoice', %s, 'PROCESSED', 'STAGE3', 1, %s, %s)
			""",
			(eid, self.branch_1, orig_name, t0, t0),
		)
		frappe.db.commit()

		si_before = frappe.db.count("Sales Invoice")
		gle_before = frappe.db.count("GL Entry")
		sle_before = frappe.db.count("Stock Ledger Entry")

		c1 = claim_next_stage3_event(
			worker_id=f"s3p-l10r11-{self.tag}", now=t0, group_keys=[gkey], recover_missing_lanes=False
		)

		# Conn 2 dead-letters orig_name & runs L10 BLOCK right after Phase A passes (before Phase B starts!)
		site = frappe.local.site
		sites_path = frappe.local.sites_path
		conn2_errors: list[Exception] = []

		def _run_l10_on_conn2() -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
					mark_anchor_dead_letter_in_tx(
						"POS Invoice",
						orig_name,
						dead_letter_event_id=f"EV-L10R11-DLQ-{self.tag}",
						now=t0 + timedelta(seconds=1),
					)
				for _ in range(5):
					r = process_dlq_propagation_batch(now=t0 + timedelta(seconds=2), batch_limit=50)
					if r.task_id is None:
						break
			except Exception as exc:
				conn2_errors.append(exc)
			finally:
				frappe.destroy()

		t2 = threading.Thread(target=_run_l10_on_conn2)
		t2.start()
		t2.join(timeout=20)
		self.assertEqual(conn2_errors, [])

		with self.assertRaises(FencingLostError):
			process_claimed_stage3_event(
				c1.group_key,
				c1.event_id,
				worker_id=c1.worker_id,
				claim_token=c1.claim_token,
				expected_group_fence_version=c1.group_fence_version,
				expected_event_fence_version=c1.event_fence_version,
				now=t0 + timedelta(seconds=3),
			)

		frappe.db.rollback()
		self.assertEqual(frappe.db.count("Sales Invoice"), si_before)
		self.assertEqual(frappe.db.count("GL Entry"), gle_before)
		self.assertEqual(frappe.db.count("Stock Ledger Entry"), sle_before)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "BLOCKED_BY_DEPENDENCY")
		# Guarded L5 release automatically freed the lane back to IDLE!
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

	def test_12_stale_worker_after_recovery_rejected_while_worker_b_consolidates_cleanly(self) -> None:
		wh = self._create_disposable_warehouse("STALE12")
		pp = self._create_disposable_pos_profile("STALE12", wh)
		self._seed_stock_in_warehouse(wh, self.item_stock, qty=10, rate=50.0)
		opening = self._create_open_pos_opening_entry(pp, self.cashier_1)
		inv_name = self._create_submitted_pos_invoice(
			pos_profile=pp, warehouse=wh, item_code=self.item_stock, opening_name=opening
		)
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)
		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=inv_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		claim_a = claim_next_stage3_event(
			worker_id=f"s3p-staleA-{self.tag}", lease_ttl_seconds=30, now=t0, group_keys=[gkey], recover_missing_lanes=False
		)

		# Lease expires -> recovery resets L5 -> IDLE and L3 -> STAGE3_RETRY_WAIT
		recover_expired_stage3_leases(now=t0 + timedelta(seconds=35), group_keys=[gkey])

		# Worker B claims and consolidates cleanly
		claim_b = claim_next_stage3_event(
			worker_id=f"s3p-winB-{self.tag}",
			lease_ttl_seconds=360,
			now=t0 + timedelta(seconds=36),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertEqual(claim_b.event_id, eid)

		# Stale Worker A attempts to process while Worker B owns the lane -> FencingLostError,
		# and guarded L5 release MUST NOT disturb Worker B's active lane claim!
		with self.assertRaises(FencingLostError):
			process_claimed_stage3_event(
				claim_a.group_key,
				claim_a.event_id,
				worker_id=claim_a.worker_id,
				claim_token=claim_a.claim_token,
				expected_group_fence_version=claim_a.group_fence_version,
				expected_event_fence_version=claim_a.event_fence_version,
				now=t0 + timedelta(seconds=37),
			)

		frappe.db.rollback()
		g_b = self._fetch_group_row(gkey)
		self.assertEqual(g_b["status"], "LOCKED")
		self.assertEqual(g_b["locked_by"], claim_b.worker_id)

		res_b = process_claimed_stage3_event(
			claim_b.group_key,
			claim_b.event_id,
			worker_id=claim_b.worker_id,
			claim_token=claim_b.claim_token,
			expected_group_fence_version=claim_b.group_fence_version,
			expected_event_fence_version=claim_b.event_fence_version,
			now=t0 + timedelta(seconds=38),
		)
		self.assertEqual(res_b.outcome, "COMPLETED")
		self.assertEqual(res_b.reconciliation_mode, "CONSOLIDATED")
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")
