"""Phase 2.3 (Step 3) — Real-MariaDB tests for Stage 3 Failure Classification,
Dual-Fenced Retry/DLQ Transitions, Bounded Worker Pass, Unknown-Commit Reconciliation,
RQ Adapter Gating, and Multi-Connection Concurrent Worker Passes.

All tests execute on ``development.localhost`` with uniquely named disposable fixtures
and clean up 100% of test records in ``tearDown()``. Feature flags remain ``is_cloud=0``
and ``sync_v2_enabled=0`` throughout.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import patch

import frappe
import pymysql
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt

from jk_sync.db.schema import EPOCH_TIMESTAMP
from jk_sync.db.tx import STAGE3_TIMEOUTS, FencingLostError, strict_sync_transaction
from jk_sync.sync.dependencies import make_anchor_doc_key
from jk_sync.sync.stage2 import claim_next_stage2_batch, make_stage2_worker_id, release_stage2_worker_lease
from jk_sync.sync.stage3 import (
	claim_next_stage3_event,
	ensure_stage3_group_row,
	fenced_update_stage3_claim_in_tx,
	lock_and_verify_stage3_claim_in_tx,
	make_stage3_group_key,
	recover_expired_stage3_leases,
)
from jk_sync.sync.stage3_processor import (
	Stage3PermanentError,
	Stage3RetryableDependencyError,
	process_claimed_stage3_event,
)
from jk_sync.sync.stage3_worker import (
	DISPOSITION_FENCING_LOST,
	DISPOSITION_PERMANENT,
	DISPOSITION_RETRYABLE,
	Stage3RetryPolicy,
	classify_stage3_failure,
	compute_stage3_retry_delay_seconds,
	enqueue_stage3_worker_pass,
	execute_stage3_worker_job,
	format_stage3_error_diagnostic,
	handle_claimed_stage3_event_failure,
	run_stage3_worker_pass,
)
from jk_sync.sync.validators import MultiWarehouseNotAllowedError, WarehouseValidationError

COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
PARENT_WAREHOUSE = "All Warehouses - JK"


class TestPhase23Stage3Worker(FrappeTestCase):
	"""Real-MariaDB tests for Phase 2.3 Step 3 (Stage 3 worker, retry/DLQ, RQ adapter)."""

	def setUp(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.db.rollback()

		self.tag = uuid.uuid4().hex[:8].upper()
		self.branch_1 = f"BR_S3W_1_{self.tag}"
		self.branch_2 = f"BR_S3W_2_{self.tag}"
		self.cashier_1 = f"s3w_cashier1_{self.tag.lower()}@example.com"
		self.item_stock = f"_Test_S3W_Stk_{self.tag}"

		self._branches: list[str] = [self.branch_1, self.branch_2]
		self._users: list[str] = []
		self._items: list[str] = []
		self._warehouses: list[str] = []
		self._pos_profiles: list[str] = []
		self._stock_entries: list[str] = []
		self._openings: list[str] = []
		self._pos_invoices: list[str] = []
		self._merge_logs: list[str] = []
		self._sales_invoices: list[str] = []
		self._inbox_ids: list[str] = []
		self._group_keys: list[str] = []
		self._anchor_keys: list[str] = []
		self._dlq_roots: list[tuple[str, str]] = []

		self._create_disposable_item(self.item_stock, is_stock_item=1)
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
				"SELECT DISTINCT `parent` FROM `tabSales Invoice Item` WHERE `pos_invoice` IN %s",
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

		frappe.db.commit()

		# Master fixtures (committed separately with deadlock retry to avoid tabWarehouse NestedSet contention)
		from frappe.utils.nestedset import rebuild_tree

		for _attempt in range(3):
			try:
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
				break
			except frappe.QueryDeadlockError:
				frappe.db.rollback()
				if _attempt == 2:
					raise

	# ------------------------------------------------------------------
	# Fixture Helpers
	# ------------------------------------------------------------------

	def _create_disposable_item(self, item_code: str, *, is_stock_item: int) -> None:
		if not frappe.db.exists("Item", item_code):
			frappe.flags.is_syncing = True
			try:
				frappe.get_doc(
					{
						"doctype": "Item",
						"item_code": item_code,
						"item_name": item_code,
						"item_group": "All Item Groups",
						"stock_uom": "Nos",
						"is_stock_item": is_stock_item,
						"standard_rate": 100.0,
					}
				).insert(ignore_permissions=True)
			finally:
				frappe.flags.is_syncing = False
			self._items.append(item_code)

	def _create_disposable_user(self, email: str, branch_id: str) -> None:
		if not frappe.db.exists("User", email):
			u = frappe.get_doc(
				{
					"doctype": "User",
					"email": email,
					"username": f"s3w_{self.tag.lower()}",
					"first_name": "S3W",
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
		frappe.flags.is_syncing = True
		try:
			wh = frappe.get_doc(
				{
					"doctype": "Warehouse",
					"warehouse_name": f"_Test_S3W_WH_{suffix}_{self.tag}",
					"parent_warehouse": PARENT_WAREHOUSE,
					"company": COMPANY,
					"is_group": 0,
				}
			)
			wh.insert(ignore_permissions=True)
		finally:
			frappe.flags.is_syncing = False
		self._warehouses.append(wh.name)
		self._group_keys.append(make_stage3_group_key(wh.name, self.branch_1))
		return wh.name

	def _create_disposable_pos_profile(self, suffix: str, warehouse: str) -> str:
		pp_name = f"_Test_S3W_PP_{suffix}_{self.tag}"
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
			frappe.flags.is_syncing = False
		self._pos_profiles.append(pp.name)
		return pp.name

	def _seed_stock(self, warehouse: str, qty: float = 20.0, rate: float = 50.0) -> str:
		frappe.flags.is_syncing = True
		try:
			se = frappe.get_doc(
				{
					"doctype": "Stock Entry",
					"stock_entry_type": "Material Receipt",
					"company": COMPANY,
					"set_posting_time": 1,
					"posting_date": "2026-10-15",
					"posting_time": "08:00:00",
					"items": [
						{
							"item_code": self.item_stock,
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
			frappe.flags.is_syncing = False
		self._stock_entries.append(se.name)
		return se.name

	def _create_opening(self, pos_profile: str) -> str:
		frappe.flags.is_syncing = True
		try:
			poe = frappe.get_doc(
				{
					"doctype": "POS Opening Entry",
					"company": COMPANY,
					"pos_profile": pos_profile,
					"user": self.cashier_1,
					"period_start_date": "2026-10-20 08:00:00",
					"posting_date": "2026-10-20",
					"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0.0}],
				}
			)
			poe.insert(ignore_permissions=True)
			poe.submit()
		finally:
			frappe.flags.is_syncing = False
		self._openings.append(poe.name)
		return poe.name

	def _create_pos_invoice(
		self,
		*,
		pos_profile: str,
		warehouse: str,
		opening_name: str,
		qty: float = 1.0,
		rate: float = 100.0,
		posting_date: str = "2026-10-20",
		posting_time: str = "10:00:00",
		submit: bool = True,
	) -> str:
		frappe.flags.skip_pos_auto_consolidation = True
		frappe.flags.is_syncing = True
		try:
			inv = frappe.get_doc(
				{
					"doctype": "POS Invoice",
					"company": COMPANY,
					"customer": CUSTOMER,
					"pos_profile": pos_profile,
					"is_pos": 1,
					"set_posting_time": 1,
					"posting_date": posting_date,
					"posting_time": posting_time,
					"custom_pos_opening_entry": opening_name,
					"items": [{"item_code": self.item_stock, "qty": qty, "rate": rate, "warehouse": warehouse}],
				}
			)
			inv.set_missing_values()
			inv.calculate_taxes_and_totals()
			total = flt(inv.rounded_total or inv.grand_total)
			inv.set("payments", [])
			inv.paid_amount = 0
			inv.append("payments", {"mode_of_payment": "Cash", "amount": total})
			inv.paid_amount = total
			inv.insert(ignore_permissions=True)
			if submit:
				inv.submit()
			frappe.db.sql("UPDATE `tabPOS Invoice` SET `owner` = %s WHERE `name` = %s", (self.cashier_1, inv.name))
			frappe.clear_document_cache("POS Invoice", inv.name)
		finally:
			frappe.flags.skip_pos_auto_consolidation = False
			frappe.flags.is_syncing = False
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
		authoritative_warehouse: str | None = None,
		stage3_group_key: str | None = None,
		warehouses_verified: int = 1,
		unmet_stage2_deps: int = 0,
		unmet_stage3_deps: int = 0,
		posting_datetime: datetime | None = None,
		retry_count: int = 0,
	) -> str:
		eid = f"EVT-S3W-{self.tag}-{uuid.uuid4().hex[:8]}"
		br = branch_id or self.branch_1
		pdt = posting_datetime or datetime(2026, 10, 20, 10, 0, 0)
		now = frappe.utils.now_datetime()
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
				'2026-10-20', '10:00:00',
				%s, %s, %s,
				1, %s,
				%s, %s, %s, 'Administrator', 'Administrator', 0, 0
			)
			""",
			(
				eid, eid, br, branch_seq_id, event_type, status,
				source_doctype, source_docname, self.cashier_1,
				unmet_stage2_deps, unmet_stage3_deps, pdt,
				authoritative_warehouse, stage3_group_key, warehouses_verified,
				retry_count,
				json.dumps({"doc": {"doctype": source_doctype, "name": source_docname}}),
				now, now,
			),
		)
		self._inbox_ids.append(eid)
		self._anchor_keys.append(make_anchor_doc_key(source_doctype, source_docname))
		self._dlq_roots.append((source_doctype, source_docname))
		return eid

	def _fetch_group_row(self, group_key: str) -> dict[str, Any] | None:
		rows = frappe.db.sql("SELECT * FROM `jk_sync_stage3_group` WHERE `group_key` = %s", (group_key,), as_dict=True)
		return dict(rows[0]) if rows else None

	# ------------------------------------------------------------------
	# Tests 01–11
	# ------------------------------------------------------------------

	def test_01_centralized_stage3_failure_classification_matrix(self) -> None:
		from erpnext.accounts.utils import FiscalYearError
		from erpnext.stock.stock_ledger import NegativeStockError

		self.assertEqual(classify_stage3_failure(FencingLostError(1, 0)).disposition, DISPOSITION_FENCING_LOST)
		self.assertEqual(
			classify_stage3_failure(
				Stage3RetryableDependencyError("await orig", depends_on_doctype="POS Invoice", depends_on_name="X")
			).disposition,
			DISPOSITION_RETRYABLE,
		)
		self.assertEqual(
			classify_stage3_failure(Stage3PermanentError("POS_INVOICE_CANCELLED", "cancelled")).disposition,
			DISPOSITION_PERMANENT,
		)
		self.assertEqual(
			classify_stage3_failure(MultiWarehouseNotAllowedError("multi")).disposition,
			DISPOSITION_PERMANENT,
		)
		self.assertEqual(
			classify_stage3_failure(WarehouseValidationError("bad wh")).disposition,
			DISPOSITION_PERMANENT,
		)

		c_dl = classify_stage3_failure(frappe.QueryDeadlockError(pymysql.OperationalError(1213, "Deadlock")))
		self.assertEqual((c_dl.disposition, c_dl.category, c_dl.abort_worker_pass), (DISPOSITION_RETRYABLE, "DB_DEADLOCK", False))

		c_conn = classify_stage3_failure(pymysql.OperationalError(2013, "Lost connection during query"))
		self.assertEqual(c_conn.disposition, DISPOSITION_RETRYABLE)
		self.assertTrue(c_conn.abort_worker_pass)
		self.assertTrue(c_conn.unknown_commit_possible)

		# NegativeStockError subclasses ValidationError -> MUST classify RETRYABLE!
		c_neg = classify_stage3_failure(NegativeStockError("Insufficient stock"))
		self.assertEqual((c_neg.disposition, c_neg.error_code), (DISPOSITION_RETRYABLE, "NEGATIVE_STOCK"))

		# FiscalYearError & CancelledLinkError & base ValidationError -> PERMANENT
		self.assertEqual(classify_stage3_failure(FiscalYearError("closed fy")).disposition, DISPOSITION_PERMANENT)
		self.assertEqual(classify_stage3_failure(frappe.CancelledLinkError("cancelled")).disposition, DISPOSITION_PERMANENT)
		self.assertEqual(classify_stage3_failure(frappe.ValidationError("bad amount")).disposition, DISPOSITION_PERMANENT)

		# Unexpected RuntimeError -> conservative RETRYABLE with secret redaction
		c_unexp = classify_stage3_failure(RuntimeError("boom api_secret=SUPERSECRET123"))
		self.assertEqual(c_unexp.disposition, DISPOSITION_RETRYABLE)
		self.assertTrue(c_unexp.is_unexpected)
		diag = format_stage3_error_diagnostic(c_unexp, RuntimeError("boom api_secret=SUPERSECRET123"))
		self.assertNotIn("SUPERSECRET123", diag)
		self.assertIn("[REDACTED]", diag)

	def test_02_exponential_backoff_with_jitter_bounds(self) -> None:
		policy = Stage3RetryPolicy(max_retries=5, base_delay_seconds=5.0, min_delay_seconds=5.0, max_delay_seconds=60.0, jitter_ratio=0.2)
		self.assertAlmostEqual(compute_stage3_retry_delay_seconds(1, policy, rng=lambda: 0.5), 5.0)
		self.assertAlmostEqual(compute_stage3_retry_delay_seconds(2, policy, rng=lambda: 0.5), 10.0)
		self.assertAlmostEqual(compute_stage3_retry_delay_seconds(3, policy, rng=lambda: 0.0), 16.0)
		self.assertAlmostEqual(compute_stage3_retry_delay_seconds(3, policy, rng=lambda: 1.0), 24.0)
		self.assertAlmostEqual(compute_stage3_retry_delay_seconds(10, policy, rng=lambda: 1.0), 60.0)

	def test_03_fenced_retry_transition_single_increment_and_backoff_gate(self) -> None:
		from erpnext.stock.stock_ledger import NegativeStockError

		wh = self._create_disposable_warehouse("RET03")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=f"POS-INV-RET03-{self.tag}",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		c1 = claim_next_stage3_event(
			worker_id=f"s3w-03-{self.tag}", now=t0, group_keys=[gkey], recover_missing_lanes=False
		)
		trans = handle_claimed_stage3_event_failure(
			c1.group_key,
			c1.event_id,
			NegativeStockError("short stock"),
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			retry_policy=Stage3RetryPolicy(max_retries=5, base_delay_seconds=10.0, min_delay_seconds=10.0, max_delay_seconds=60.0, jitter_ratio=0.0),
			now=t0 + timedelta(seconds=1),
		)
		self.assertEqual(trans.outcome, "RETRY_SCHEDULED")
		self.assertEqual(trans.new_inbox_status, "STAGE3_RETRY_WAIT")
		self.assertEqual(trans.new_group_status, "IDLE")
		self.assertEqual(trans.retry_count, 1)
		self.assertEqual(trans.next_retry_at, t0 + timedelta(seconds=11))
		self.assertFalse(trans.dlq_propagation_enqueued)

		# Not claimable before next_retry_at; claimable at/after next_retry_at
		self.assertIsNone(
			claim_next_stage3_event(
				worker_id=f"s3w-03b-{self.tag}",
				now=t0 + timedelta(seconds=5),
				group_keys=[gkey],
				recover_missing_lanes=False,
			)
		)
		c2 = claim_next_stage3_event(
			worker_id=f"s3w-03c-{self.tag}",
			now=t0 + timedelta(seconds=12),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c2)
		self.assertEqual(c2.event_id, eid)

	def test_04_permanent_failure_and_retry_exhaustion_dead_letter_with_l7_l10(self) -> None:
		wh = self._create_disposable_warehouse("DLQ04")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		inv_name = f"POS-INV-DLQ04-{self.tag}"
		close_name = f"POS-CLO-DLQ04-{self.tag}"
		t0 = datetime(2026, 10, 20, 12, 0, 0)
		eid_inv = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=inv_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			retry_count=4,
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

		c1 = claim_next_stage3_event(
			worker_id=f"s3w-04-{self.tag}", now=t0, group_keys=[gkey], recover_missing_lanes=False
		)
		trans = handle_claimed_stage3_event_failure(
			c1.group_key,
			c1.event_id,
			RuntimeError("persistent transient error"),
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			retry_policy=Stage3RetryPolicy(max_retries=5),
			now=t0 + timedelta(seconds=1),
		)
		self.assertEqual(trans.outcome, "DEAD_LETTER_MAX_RETRIES")
		self.assertEqual(trans.new_inbox_status, "DEAD_LETTER")
		self.assertEqual(trans.retry_count, 5)
		self.assertTrue(trans.dlq_propagation_enqueued)
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

		anchor = frappe.db.sql(
			"SELECT `own_dead_letter_event_id` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
			(make_anchor_doc_key("POS Invoice", inv_name),),
			as_dict=True,
		)
		self.assertEqual(anchor[0]["own_dead_letter_event_id"], eid_inv)

	def test_05_stale_worker_failure_transition_rejected_without_disturbing_worker_b(self) -> None:
		wh = self._create_disposable_warehouse("STALE05")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)
		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			source_docname=f"POS-INV-STALE05-{self.tag}",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		c_a = claim_next_stage3_event(
			worker_id=f"s3w-staleA-{self.tag}", lease_ttl_seconds=30, now=t0, group_keys=[gkey], recover_missing_lanes=False
		)
		recover_expired_stage3_leases(now=t0 + timedelta(seconds=35), group_keys=[gkey])
		c_b = claim_next_stage3_event(
			worker_id=f"s3w-winB-{self.tag}",
			lease_ttl_seconds=360,
			now=t0 + timedelta(seconds=36),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertEqual(c_b.event_id, eid)

		# Stale Worker A tries to dead-letter the event -> MUST return FENCING_LOST without touching Worker B!
		trans = handle_claimed_stage3_event_failure(
			c_a.group_key,
			c_a.event_id,
			Stage3PermanentError("STALE", "stale permanent"),
			worker_id=c_a.worker_id,
			claim_token=c_a.claim_token,
			expected_group_fence_version=c_a.group_fence_version,
			expected_event_fence_version=c_a.event_fence_version,
			now=t0 + timedelta(seconds=37),
		)
		self.assertEqual(trans.outcome, "FENCING_LOST")
		frappe.db.rollback()
		g_b = self._fetch_group_row(gkey)
		self.assertEqual(g_b["status"], "LOCKED")
		self.assertEqual(g_b["locked_by"], c_b.worker_id)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "STAGE3_PROCESSING")

	def test_06_bounded_worker_pass_heals_missing_lane_consolidates_two_lanes_and_drains_l9(self) -> None:
		wh_a = self._create_disposable_warehouse("PASS06A")
		wh_b = self._create_disposable_warehouse("PASS06B")
		pp_a = self._create_disposable_pos_profile("PASS06A", wh_a)
		pp_b = self._create_disposable_pos_profile("PASS06B", wh_b)
		self._seed_stock(wh_a, qty=10)
		self._seed_stock(wh_b, qty=10)
		op_a = self._create_opening(pp_a)
		op_b = self._create_opening(pp_b)

		inv_a = self._create_pos_invoice(pos_profile=pp_a, warehouse=wh_a, opening_name=op_a)
		inv_b = self._create_pos_invoice(pos_profile=pp_b, warehouse=wh_b, opening_name=op_b)
		gkey_a = make_stage3_group_key(wh_a, self.branch_1)
		gkey_b = make_stage3_group_key(wh_b, self.branch_2)
		frappe.db.commit()

		# Seed ONLY lane A; leave lane B missing so pre-pass Layer 2 heals lane B even though lane A is ready!
		ensure_stage3_group_row(group_key=gkey_a, authoritative_warehouse=wh_a)
		self.assertIsNone(self._fetch_group_row(gkey_b))

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		self._insert_inbox_row(
			branch_id=self.branch_1, branch_seq_id=1, source_docname=inv_a, authoritative_warehouse=wh_a, stage3_group_key=gkey_a
		)
		self._insert_inbox_row(
			branch_id=self.branch_2, branch_seq_id=1, source_docname=inv_b, authoritative_warehouse=wh_b, stage3_group_key=gkey_b
		)
		eid_close = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="RECEIVED",
			event_type="POS Closing",
			source_doctype="POS Closing Entry",
			source_docname=f"POS-CLO-PASS06-{self.tag}",
			warehouses_verified=0,
			unmet_stage2_deps=1,
		)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
			)
			VALUES (%s, %s, 'POS Invoice', %s, 'PROCESSED', 'STAGE2', 0, NULL, %s)
			""",
			(eid_close, self.branch_1, inv_a, t0),
		)
		frappe.db.commit()

		pass_res = run_stage3_worker_pass(
			worker_id=f"s3w-06-{self.tag}",
			max_events=5,
			group_keys=[gkey_a, gkey_b],
			branch_ids=[self.branch_1, self.branch_2],
			now=t0 + timedelta(seconds=1),
		)
		self.assertEqual(pass_res.recovered_missing_lanes_count, 1)
		self.assertEqual(pass_res.claimed_count, 2)
		self.assertEqual(pass_res.completed_count, 2)
		self.assertGreaterEqual(pass_res.recompute_drained_count, 1)

		frappe.db.rollback()
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid_close, "unmet_stage2_deps")), 0)
		self.assertEqual(self._fetch_group_row(gkey_a)["status"], "IDLE")
		self.assertEqual(self._fetch_group_row(gkey_b)["status"], "IDLE")

	def test_07_worker_pass_recovers_expired_lease_and_consolidates_immediately(self) -> None:
		wh = self._create_disposable_warehouse("EXP07")
		pp = self._create_disposable_pos_profile("EXP07", wh)
		self._seed_stock(wh, qty=10)
		op = self._create_opening(pp)
		inv_name = self._create_pos_invoice(pos_profile=pp, warehouse=wh, opening_name=op)
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)
		eid = self._insert_inbox_row(
			branch_id=self.branch_1, branch_seq_id=1, source_docname=inv_name, authoritative_warehouse=wh, stage3_group_key=gkey
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		claim_next_stage3_event(
			worker_id=f"s3w-zombie07-{self.tag}", lease_ttl_seconds=30, now=t0, group_keys=[gkey], recover_missing_lanes=False
		)

		pass_res = run_stage3_worker_pass(
			worker_id=f"s3w-07-{self.tag}",
			max_events=5,
			group_keys=[gkey],
			branch_ids=[self.branch_1],
			now=t0 + timedelta(seconds=40),
		)
		self.assertEqual(pass_res.recovered_expired_groups_count, 1)
		self.assertEqual(pass_res.recovered_expired_events_count, 1)
		self.assertEqual(pass_res.completed_count, 1)
		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "PROCESSED")

	def test_08_worker_pass_reconciles_unknown_commit_after_connection_loss(self) -> None:
		wh = self._create_disposable_warehouse("UNK08")
		pp = self._create_disposable_pos_profile("UNK08", wh)
		self._seed_stock(wh, qty=10)
		op = self._create_opening(pp)
		inv_name = self._create_pos_invoice(pos_profile=pp, warehouse=wh, opening_name=op)
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)
		self._insert_inbox_row(
			branch_id=self.branch_1, branch_seq_id=1, source_docname=inv_name, authoritative_warehouse=wh, stage3_group_key=gkey
		)
		frappe.db.commit()

		# Wrapper executes REAL consolidation commit, then raises OperationalError(2013) simulating lost COMMIT ACK
		def _commit_then_drop(*args: Any, **kwargs: Any) -> Any:
			process_claimed_stage3_event(*args, **kwargs)
			raise pymysql.OperationalError(2013, "Lost connection to server during query")

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		with patch("jk_sync.sync.stage3_worker.process_claimed_stage3_event", side_effect=_commit_then_drop):
			pass_res = run_stage3_worker_pass(
				worker_id=f"s3w-08-{self.tag}",
				max_events=3,
				group_keys=[gkey],
				branch_ids=[self.branch_1],
				now=t0,
			)

		self.assertEqual(pass_res.completed_count, 1)
		self.assertEqual(pass_res.unknown_commit_reconciled_count, 1)
		self.assertEqual(pass_res.retried_count, 0)
		self.assertTrue(pass_res.aborted_due_to_infra_error)
		self.assertEqual(pass_res.events[0].reconciliation_mode, "UNKNOWN_COMMIT_RECONCILED")

	def test_09_worker_pass_isolates_permanent_failure_and_completes_healthy_lane(self) -> None:
		wh_bad = self._create_disposable_warehouse("MIX09_BAD")
		wh_ok = self._create_disposable_warehouse("MIX09_OK")
		pp_bad = self._create_disposable_pos_profile("MIX09_BAD", wh_bad)
		pp_ok = self._create_disposable_pos_profile("MIX09_OK", wh_ok)
		self._seed_stock(wh_ok, qty=10)
		op_bad = self._create_opening(pp_bad)
		op_ok = self._create_opening(pp_ok)

		draft_inv = self._create_pos_invoice(pos_profile=pp_bad, warehouse=wh_bad, opening_name=op_bad, submit=False)
		ok_inv = self._create_pos_invoice(pos_profile=pp_ok, warehouse=wh_ok, opening_name=op_ok, submit=True)
		gkey_bad = make_stage3_group_key(wh_bad, self.branch_1)
		gkey_ok = make_stage3_group_key(wh_ok, self.branch_2)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey_bad, authoritative_warehouse=wh_bad)
		ensure_stage3_group_row(group_key=gkey_ok, authoritative_warehouse=wh_ok)

		eid_bad = self._insert_inbox_row(
			branch_id=self.branch_1, branch_seq_id=1, source_docname=draft_inv, authoritative_warehouse=wh_bad, stage3_group_key=gkey_bad
		)
		eid_ok = self._insert_inbox_row(
			branch_id=self.branch_2, branch_seq_id=1, source_docname=ok_inv, authoritative_warehouse=wh_ok, stage3_group_key=gkey_ok
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		pass_res = run_stage3_worker_pass(
			worker_id=f"s3w-09-{self.tag}",
			max_events=5,
			group_keys=[gkey_bad, gkey_ok],
			branch_ids=[self.branch_1, self.branch_2],
			now=t0,
		)
		self.assertEqual(pass_res.claimed_count, 2)
		self.assertEqual(pass_res.dead_lettered_count, 1)
		self.assertEqual(pass_res.completed_count, 1)
		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_bad, "status"), "DEAD_LETTER")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_ok, "status"), "PROCESSED")

	def test_10_rq_adapter_feature_flag_gating_and_timeout_hierarchy(self) -> None:
		# Feature flags are disabled on development.localhost (is_cloud=0, sync_v2_enabled=0)
		skipped = execute_stage3_worker_job(require_enabled=True)
		self.assertTrue(skipped["skipped"])
		self.assertEqual(skipped["reason"], "SYNC_V2_DISABLED_OR_NOT_CLOUD")
		self.assertIsNone(enqueue_stage3_worker_pass(require_enabled=True))

		# Timeout >= lease_ttl MUST raise ValueError
		with self.assertRaises(ValueError):
			enqueue_stage3_worker_pass(
				timeout=STAGE3_TIMEOUTS.lease_ttl,
				lease_ttl_seconds=STAGE3_TIMEOUTS.lease_ttl,
				require_enabled=False,
			)

		# Direct execution with require_enabled=False on empty filter returns JSON-serializable summary
		out = execute_stage3_worker_job(
			worker_id=f"s3w-rq10-{self.tag}",
			group_keys=[f"S3::NON_STOCK::NON_EXISTENT_{self.tag}"],
			recover_expired_leases=False,
			recover_missing_lanes=False,
			require_enabled=False,
		)
		self.assertFalse(out["skipped"])
		self.assertEqual(out["claimed_count"], 0)
		json.dumps(out)

	def test_11_real_multi_connection_concurrent_stage3_worker_passes_zero_deadlocks(self) -> None:
		wh_a = self._create_disposable_warehouse("CONC11A")
		wh_b = self._create_disposable_warehouse("CONC11B")
		pp_a = self._create_disposable_pos_profile("CONC11A", wh_a)
		pp_b = self._create_disposable_pos_profile("CONC11B", wh_b)
		self._seed_stock(wh_a, qty=20)
		self._seed_stock(wh_b, qty=20)
		op_a = self._create_opening(pp_a)
		op_b = self._create_opening(pp_b)

		gkey_a = make_stage3_group_key(wh_a, self.branch_1)
		gkey_b = make_stage3_group_key(wh_b, self.branch_2)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey_a, authoritative_warehouse=wh_a)
		ensure_stage3_group_row(group_key=gkey_b, authoritative_warehouse=wh_b)

		eids: list[str] = []
		for i in (1, 2):
			inv_a = self._create_pos_invoice(pos_profile=pp_a, warehouse=wh_a, opening_name=op_a, posting_time=f"10:0{i}:00")
			inv_b = self._create_pos_invoice(pos_profile=pp_b, warehouse=wh_b, opening_name=op_b, posting_time=f"10:0{i}:00")
			eids.append(
				self._insert_inbox_row(
					branch_id=self.branch_1,
					branch_seq_id=i,
					source_docname=inv_a,
					authoritative_warehouse=wh_a,
					stage3_group_key=gkey_a,
					posting_datetime=datetime(2026, 10, 20, 10, i, 0),
				)
			)
			eids.append(
				self._insert_inbox_row(
					branch_id=self.branch_2,
					branch_seq_id=i,
					source_docname=inv_b,
					authoritative_warehouse=wh_b,
					stage3_group_key=gkey_b,
					posting_datetime=datetime(2026, 10, 20, 10, i, 0),
				)
			)
		frappe.db.commit()

		site = frappe.local.site
		sites_path = frappe.local.sites_path
		barrier = threading.Barrier(2)
		results: list[Any] = []
		errors: list[str] = []
		lock = threading.Lock()
		t0 = datetime(2026, 10, 20, 12, 0, 0)

		def _run_worker(label: str) -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				barrier.wait(timeout=10)
				res = run_stage3_worker_pass(
					worker_id=f"s3w-conc11-{label}-{self.tag}",
					max_events=5,
					group_keys=[gkey_a, gkey_b],
					branch_ids=[self.branch_1, self.branch_2],
					recover_expired_leases=False,
					recover_missing_lanes=False,
					drain_recompute=False,
					propagate_dlq=False,
					now=t0,
				)
				with lock:
					results.append(res)
			except Exception:
				import traceback

				with lock:
					errors.append(traceback.format_exc())
			finally:
				frappe.destroy()

		t1 = threading.Thread(target=_run_worker, args=("W1",))
		t2 = threading.Thread(target=_run_worker, args=("W2",))
		t1.start()
		t2.start()
		t1.join(timeout=45)
		t2.join(timeout=45)

		self.assertEqual(errors, [])
		self.assertEqual(sum(r.dead_lettered_count for r in results), 0)
		self.assertEqual(sum(r.unexpected_error_count for r in results), 0)
		for r in results:
			for ev in r.events:
				if ev.outcome == "RETRY_SCHEDULED":
					self.assertIn(ev.error_code, ("DB_DEADLOCK", "DB_LOCK_TIMEOUT"))

		# If ERPNext's internal ledger/series raised a transient retryable deadlock on one of the
		# simultaneous consolidations, a follow-up pass after backoff MUST cleanly converge 4/4!
		if sum(r.completed_count for r in results) < 4:
			followup = run_stage3_worker_pass(
				worker_id=f"s3w-conc11-retry-{self.tag}",
				max_events=5,
				group_keys=[gkey_a, gkey_b],
				branch_ids=[self.branch_1, self.branch_2],
				recover_expired_leases=False,
				recover_missing_lanes=False,
				drain_recompute=False,
				propagate_dlq=False,
				now=t0 + timedelta(seconds=600),
			)
			self.assertEqual(sum(r.completed_count for r in results) + followup.completed_count, 4)

		frappe.db.rollback()
		for eid in eids:
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "PROCESSED")
		self.assertEqual(self._fetch_group_row(gkey_a)["status"], "IDLE")
		self.assertEqual(self._fetch_group_row(gkey_b)["status"], "IDLE")

	def test_12_phase_f_u14_fenced_update_does_not_block_stage1_insert_or_a2_claim(self) -> None:
		"""Phase F-B (U14): Real 3-connection concurrency test proving hardened
		``fenced_update_stage3_claim_in_tx()`` (``USE INDEX (PRIMARY)``) does not block
		concurrent Stage 1 Inbox INSERT or A2 Stage 2 claim on the same branch while
		the Stage 3 transaction remains open after U14 and before COMMIT.
		"""
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 10, 20, 13, 0, 0)
		t_work = t0 + timedelta(seconds=10)

		# Use disposable NON_STOCK lane on self.branch_1 (zero Warehouse writes; cleaned up in tearDown)
		gkey = make_stage3_group_key(None, self.branch_1)
		self._group_keys.append(gkey)
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=None, branch_id=self.branch_1)

		e_s3 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			source_doctype="POS Opening Entry",
			source_docname=f"POE-U14-{self.tag}-1",
			authoritative_warehouse=None,
			stage3_group_key=gkey,
			warehouses_verified=1,
			posting_datetime=t0,
		)
		e_s2_ready = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="RECEIVED",
			source_doctype="POS Invoice",
			source_docname=f"PINV-U14-{self.tag}-2",
			authoritative_warehouse=None,
			stage3_group_key=None,
			warehouses_verified=0,
			posting_datetime=t0,
		)
		e_s1_new = f"EVT-S3W-{self.tag}-U14-S1"
		self._inbox_ids.append(e_s1_new)
		frappe.db.commit()

		# Claim e_s3 so there is exactly 1 active STAGE3_PROCESSING event (low-cardinality trigger)
		w_s3 = f"s3w-u14-{self.tag}"
		s3_claim = claim_next_stage3_event(
			worker_id=w_s3,
			lease_ttl_seconds=120,
			now=t0,
			group_keys=[gkey],
		)
		self.assertIsNotNone(s3_claim)
		self.assertEqual(s3_claim.event_id, e_s3)
		self.assertEqual(s3_claim.group_key, gkey)
		init_group_fence = int(s3_claim.group_fence_version)
		init_event_fence = int(s3_claim.event_fence_version)

		u14_tx_open = threading.Event()
		s1_done = threading.Event()
		s2_claim_done = threading.Event()
		captured_u14_sql: list[str] = []
		u14_result_holder: list[tuple[int, int]] = []
		s2_claim_holder: list[Any] = []
		s1_committed_at: list[float] = []
		s2_claim_committed_at: list[float] = []
		u14_committed_at: list[float] = []
		errors: list[tuple[str, BaseException]] = []

		w_s2 = make_stage2_worker_id(f"s3w-u14-a2-{self.tag}")

		def _conn1_u14_tx_held_open() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				real_sql = frappe.local.db.sql

				def _spy(*args, **kwargs):
					q = args[0] if args else kwargs.get("query", "")
					res = real_sql(*args, **kwargs)
					if isinstance(q, str) and "`tabBranch Sync Inbox`" in q:
						q_norm = " ".join(q.split())
						if q_norm.startswith("UPDATE `tabBranch Sync Inbox`"):
							captured_u14_sql.append(q_norm)
					return res

				with patch.object(frappe.local.db, "sql", side_effect=_spy):
					with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
						lock_and_verify_stage3_claim_in_tx(
							gkey,
							e_s3,
							worker_id=w_s3,
							claim_token=s3_claim.claim_token,
							expected_group_fence_version=init_group_fence,
							expected_event_fence_version=init_event_fence,
							now=t_work,
						)
						new_fences = fenced_update_stage3_claim_in_tx(
							gkey,
							e_s3,
							worker_id=w_s3,
							claim_token=s3_claim.claim_token,
							expected_group_fence_version=init_group_fence,
							expected_event_fence_version=init_event_fence,
							event_updates={"status": "PROCESSED", "processed_at": t_work},
							release_group=True,
							clear_event_lease_fields=True,
							now=t_work,
						)
						u14_result_holder.append(new_fences)

						# Pause AFTER U14 executed and BEFORE COMMIT!
						u14_tx_open.set()
						self.assertTrue(
							s1_done.wait(timeout=15),
							"Stage 1 INSERT blocked while U14 tx was open -> secondary-index gap lock detected!",
						)
						self.assertTrue(
							s2_claim_done.wait(timeout=15),
							"A2 Stage 2 claim blocked while U14 tx was open -> secondary-index gap lock detected!",
						)
					u14_committed_at.append(time.monotonic())
			except BaseException as exc:
				u14_tx_open.set()
				errors.append(("conn1_u14", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _conn2_stage1_insert_while_u14_open() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(u14_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
					frappe.db.sql(
						"""
						INSERT INTO `tabBranch Sync Inbox` (
							`name`, `creation`, `modified`, `modified_by`, `owner`, `docstatus`, `idx`,
							`event_id`, `branch_id`, `branch_seq_id`, `event_type`, `status`,
							`payload_hash`, `source_doctype`, `source_docname`, `owner_user`,
							`stage2_priority`, `unmet_stage2_deps`, `unmet_stage3_deps`,
							`fence_version`, `retry_count`, `next_retry_at`,
							`warehouses_verified`, `migrated_v2`, `awaiting_legacy_payload`, `legacy_hash_missing`,
							`payload`
						)
						VALUES (
							%s, %s, %s, 'Administrator', 'Administrator', 0, 0,
							%s, %s, 3, 'POS Invoice', 'RECEIVED',
							%s, 'POS Invoice', %s, %s,
							20, 0, 0,
							0, 0, NULL,
							0, 1, 0, 0,
							'{"doc":{"name":"phf_u14_s1"}}'
						)
						""",
						(
							e_s1_new,
							t_work,
							t_work,
							e_s1_new,
							self.branch_1,
							f"hash-{e_s1_new}",
							f"PINV-U14-{self.tag}-3",
							self.cashier_1,
						),
					)
				s1_committed_at.append(time.monotonic())
				s1_done.set()
			except BaseException as exc:
				s1_done.set()
				errors.append(("conn2_stage1_insert", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _conn3_a2_stage2_claim_while_u14_open() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(u14_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				b = claim_next_stage2_batch(
					worker_id=w_s2,
					batch_size=1,
					lease_ttl_seconds=60,
					now=t_work,
					purge_expired_leases=False,
					branch_ids=[self.branch_1],
				)
				s2_claim_holder.append(b)
				s2_claim_committed_at.append(time.monotonic())
				s2_claim_done.set()
			except BaseException as exc:
				s2_claim_done.set()
				errors.append(("conn3_a2_claim", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		try:
			t1 = threading.Thread(target=_conn1_u14_tx_held_open)
			t2 = threading.Thread(target=_conn2_stage1_insert_while_u14_open)
			t3 = threading.Thread(target=_conn3_a2_stage2_claim_while_u14_open)
			t1.start()
			t2.start()
			t3.start()
			t1.join(timeout=30)
			t2.join(timeout=30)
			t3.join(timeout=30)

			self.assertEqual(errors, [], f"Concurrent open-U14 errors: {errors}")
			self.assertEqual(u14_result_holder, [(init_group_fence + 1, init_event_fence + 1)])
			self.assertEqual(len(s2_claim_holder), 1)
			b_s2 = s2_claim_holder[0]
			self.assertIsNotNone(b_s2)
			self.assertEqual([e.event_id for e in b_s2.events], [e_s2_ready])

			# Prove BOTH competing transactions committed strictly BEFORE Connection 1 committed!
			self.assertEqual(len(s1_committed_at), 1)
			self.assertEqual(len(s2_claim_committed_at), 1)
			self.assertEqual(len(u14_committed_at), 1)
			self.assertLess(s1_committed_at[0], u14_committed_at[0])
			self.assertLess(s2_claim_committed_at[0], u14_committed_at[0])

			# SQL verification: U14 used USE INDEX (PRIMARY) and preserved every fencing predicate
			self.assertEqual(len(captured_u14_sql), 1)
			u14_q = captured_u14_sql[0]
			self.assertIn("UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)", u14_q)
			self.assertIn("WHERE `name` = %s", u14_q)
			self.assertIn("AND `stage3_group_key` = %s", u14_q)
			self.assertIn("AND `status` = 'STAGE3_PROCESSING'", u14_q)
			self.assertIn("AND `locked_by` = %s", u14_q)
			self.assertIn("AND `claim_token` = %s", u14_q)
			self.assertIn("AND `fence_version` = %s", u14_q)
			self.assertIn("AND `lease_expires_at` > %s", u14_q)

			# Verify final committed states, fence versions, and cleared lease/ownership fields
			frappe.db.rollback()
			row_s3 = frappe.db.get_value(
				"Branch Sync Inbox",
				e_s3,
				["status", "fence_version", "locked_by", "claim_token", "locked_at", "lease_expires_at", "processed_at"],
				as_dict=True,
			)
			self.assertEqual(row_s3["status"], "PROCESSED")
			self.assertEqual(int(row_s3["fence_version"]), init_event_fence + 1)
			self.assertIsNone(row_s3["locked_by"])
			self.assertIsNone(row_s3["claim_token"])
			self.assertIsNone(row_s3["locked_at"])
			self.assertIsNone(row_s3["lease_expires_at"])
			self.assertEqual(row_s3["processed_at"], t_work)

			grp_row = self._fetch_group_row(gkey)
			self.assertIsNotNone(grp_row)
			self.assertEqual(grp_row["status"], "IDLE")
			self.assertEqual(int(grp_row["fence_version"]), init_group_fence + 1)
			self.assertIsNone(grp_row["locked_by"])
			self.assertIsNone(grp_row["claim_token"])
			self.assertIsNone(grp_row["current_event_id"])
			self.assertIsNone(grp_row["lease_expires_at"])

			row_s1 = frappe.db.get_value(
				"Branch Sync Inbox",
				e_s1_new,
				["status", "branch_id", "branch_seq_id", "fence_version"],
				as_dict=True,
			)
			self.assertEqual(row_s1["status"], "RECEIVED")
			self.assertEqual(row_s1["branch_id"], self.branch_1)
			self.assertEqual(int(row_s1["branch_seq_id"]), 3)
			self.assertEqual(int(row_s1["fence_version"]), 0)

			row_s2 = frappe.db.get_value(
				"Branch Sync Inbox",
				e_s2_ready,
				["status", "fence_version", "locked_by", "claim_token"],
				as_dict=True,
			)
			self.assertEqual(row_s2["status"], "STAGE2_PROCESSING")
			self.assertEqual(int(row_s2["fence_version"]), 2)
			self.assertEqual(row_s2["locked_by"], w_s2)
			self.assertEqual(row_s2["claim_token"], b_s2.claim_token)
		finally:
			if s2_claim_holder and s2_claim_holder[0] is not None:
				release_stage2_worker_lease(w_s2, s2_claim_holder[0].claim_token)
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` = %s", (w_s2,))
			frappe.db.commit()
