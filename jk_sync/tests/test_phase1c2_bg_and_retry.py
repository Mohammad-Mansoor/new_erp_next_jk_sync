"""Isolated Phase 1C.2 tests for 1:1 >=10 background consolidation (Option A) and safe retry().

Exercises real Frappe ``enqueue(..., enqueue_after_commit=True, deduplicate=True, now=False)``,
``execute_job()``, ``CustomPOSClosingEntry.on_submit()``, ``CustomPOSClosingEntry.retry()``,
and ``consolidate_closing_entry_1to1_bg()`` on ``development.localhost`` without interfering
with live RQ workers and without leaving any test records behind.
"""

from __future__ import annotations

import threading
import time
import uuid
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt
from frappe.utils.background_jobs import execute_job
from rq.queue import Queue as RQQueue

from erpnext.accounts.doctype.pos_invoice.pos_invoice import make_sales_return
from erpnext.accounts.doctype.pos_invoice_merge_log import pos_invoice_merge_log as ml_module
from erpnext.accounts.doctype.pos_invoice_merge_log.pos_invoice_merge_log import (
	POSInvoiceMergeLog,
)
from erpnext.accounts.doctype.pos_opening_entry.pos_opening_entry import POSOpeningEntry
from erpnext.selling.page.point_of_sale.point_of_sale import check_opening_entry
from jahan_kodak.api import pos_consolidation as pc_module
from jahan_kodak.api.pos_consolidation import (
	consolidate_closing_entry_1to1_bg,
	consolidate_single_pos_invoice_in_tx,
	enqueue_1to1_consolidation_for_closing,
)
from jk_sync.db.tx import strict_sync_transaction

POS_PROFILE = "Kabul Cash Register"
COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
WAREHOUSE = "Kabul Center - JK"
CASHIER_USER = "mmsafi5207@gmail.com"


class TestPhase1C2BgAndRetry(FrappeTestCase):
	"""Every test uses a unique disposable Item and cleans up all committed test records in tearDown."""

	def setUp(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = True
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.db.rollback()

		self._item_code = f"_Test_P1C2_BG_{uuid.uuid4().hex[:8]}"
		self._openings: list[str] = []
		self._closings: list[str] = []
		self._pos_invoices: list[str] = []
		self._merge_logs: list[str] = []
		self._sales_invoices: list[str] = []
		self._stock_entries: list[str] = []
		self._pos_profiles: list[str] = []
		self._error_log_cutoff = frappe.utils.now_datetime()

		# Opening stock qty=100, rate=100 so all multi-invoice shifts have ample stock
		item = frappe.get_doc(
			{
				"doctype": "Item",
				"item_code": self._item_code,
				"item_name": self._item_code,
				"item_group": frappe.db.get_value("Item Group", {"is_group": 0}, "name") or "All Item Groups",
				"stock_uom": "Nos",
				"is_stock_item": 1,
				"valuation_rate": 100.0,
			}
		)
		item.insert(ignore_permissions=True)

		se = frappe.get_doc(
			{
				"doctype": "Stock Entry",
				"stock_entry_type": "Material Receipt",
				"company": COMPANY,
				"posting_date": "2026-10-19",
				"posting_time": "07:00:00",
				"set_posting_time": 1,
				"items": [
					{
						"item_code": self._item_code,
						"t_warehouse": WAREHOUSE,
						"qty": 100,
						"basic_rate": 100.0,
					}
				],
			}
		)
		se.insert(ignore_permissions=True)
		se.submit()
		self._stock_entries.append(se.name)
		frappe.db.commit()

	def tearDown(self) -> None:
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.set_user("Administrator")
		frappe.db.rollback()

		# Clear any pending per-request guard
		pending = getattr(frappe.local, "_pending_pos_closing_merge_jobs", None)
		if pending is not None:
			pending.clear()

		# Discover all merge logs / sales invoices created for our disposable POS Invoices
		if self._pos_invoices:
			ml_names = frappe.db.sql(
				"""
				SELECT DISTINCT parent
				FROM `tabPOS Invoice Reference`
				WHERE pos_invoice IN %s AND parenttype = 'POS Invoice Merge Log'
				""",
				(tuple(self._pos_invoices),),
			)
			for (ml_name,) in ml_names:
				if ml_name and ml_name not in self._merge_logs:
					self._merge_logs.append(ml_name)

			si_names = frappe.db.sql(
				"""
				SELECT DISTINCT parent
				FROM `tabSales Invoice Item`
				WHERE pos_invoice IN %s
				""",
				(tuple(self._pos_invoices),),
			)
			for (si_name,) in si_names:
				if si_name and si_name not in self._sales_invoices:
					self._sales_invoices.append(si_name)

		if self._merge_logs:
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
				frappe.db.sql(
					f"DELETE FROM `{ledger_tbl}` WHERE `voucher_no` IN %s",
					(tuple(all_vouchers),),
				)
			frappe.db.sql(
				"DELETE FROM `tabRepost Item Valuation` WHERE `voucher_no` IN %s",
				(tuple(all_vouchers),),
			)

		if self._sales_invoices:
			for child in (
				"tabSales Invoice Item",
				"tabSales Invoice Payment",
				"tabSales Taxes and Charges",
				"tabPayment Schedule",
				"tabPacked Item",
			):
				frappe.db.sql(
					f"DELETE FROM `{child}` WHERE `parent` IN %s",
					(tuple(self._sales_invoices),),
				)
			frappe.db.sql(
				"DELETE FROM `tabSales Invoice` WHERE `name` IN %s",
				(tuple(self._sales_invoices),),
			)

		if self._merge_logs:
			frappe.db.sql(
				"DELETE FROM `tabPOS Invoice Reference` WHERE `parent` IN %s",
				(tuple(self._merge_logs),),
			)
			frappe.db.sql(
				"DELETE FROM `tabPOS Invoice Merge Log` WHERE `name` IN %s",
				(tuple(self._merge_logs),),
			)

		if self._closings:
			for child in (
				"tabPOS Invoice Reference",
				"tabPOS Closing Entry Detail",
				"tabPOS Closing Entry Taxes",
			):
				frappe.db.sql(
					f"DELETE FROM `{child}` WHERE `parent` IN %s",
					(tuple(self._closings),),
				)
			frappe.db.sql(
				"DELETE FROM `tabPOS Closing Entry` WHERE `name` IN %s",
				(tuple(self._closings),),
			)

		if self._pos_invoices:
			for child in (
				"tabPOS Invoice Item",
				"tabSales Invoice Payment",
				"tabSales Taxes and Charges",
				"tabPayment Schedule",
				"tabPacked Item",
			):
				frappe.db.sql(
					f"DELETE FROM `{child}` WHERE `parent` IN %s",
					(tuple(self._pos_invoices),),
				)
			frappe.db.sql(
				"DELETE FROM `tabPOS Invoice` WHERE `name` IN %s",
				(tuple(self._pos_invoices),),
			)

		if self._openings:
			frappe.db.sql(
				"DELETE FROM `tabPOS Opening Entry Detail` WHERE `parent` IN %s",
				(tuple(self._openings),),
			)
			frappe.db.sql(
				"DELETE FROM `tabPOS Opening Entry` WHERE `name` IN %s",
				(tuple(self._openings),),
			)

		if self._stock_entries:
			frappe.db.sql(
				"DELETE FROM `tabStock Entry Detail` WHERE `parent` IN %s",
				(tuple(self._stock_entries),),
			)
			frappe.db.sql(
				"DELETE FROM `tabStock Entry` WHERE `name` IN %s",
				(tuple(self._stock_entries),),
			)

		if self._pos_profiles:
			for child in (
				"tabPOS Profile User",
				"tabPOS Payment Method",
				"tabPOS Item Group",
				"tabPOS Customer Group",
			):
				frappe.db.sql(
					f"DELETE FROM `{child}` WHERE `parent` IN %s",
					(tuple(self._pos_profiles),),
				)
			frappe.db.sql(
				"DELETE FROM `tabPOS Profile` WHERE `name` IN %s",
				(tuple(self._pos_profiles),),
			)

		# Clean up disposable Item and its Bin / Item Default / Version / Error Log rows
		frappe.db.sql("DELETE FROM `tabBin` WHERE `item_code` = %s", (self._item_code,))
		frappe.db.sql("DELETE FROM `tabItem Default` WHERE `parent` = %s", (self._item_code,))
		frappe.db.sql("DELETE FROM `tabUOM Conversion Detail` WHERE `parent` = %s", (self._item_code,))
		frappe.db.sql("DELETE FROM `tabItem` WHERE `name` = %s", (self._item_code,))
		if all_vouchers:
			frappe.db.sql("DELETE FROM `tabVersion` WHERE `docname` IN %s", (tuple(all_vouchers),))
			frappe.db.sql("DELETE FROM `tabComment` WHERE `reference_name` IN %s", (tuple(all_vouchers),))
		frappe.db.sql(
			"""
			DELETE FROM `tabError Log`
			WHERE `method` = 'jahan_kodak.api.pos_consolidation.consolidate_closing_entry_1to1_bg'
				AND `creation` >= %s
			""",
			(self._error_log_cutoff,),
		)
		frappe.db.commit()

	def _create_disposable_pos_profile(self) -> str:
		"""Clone Kabul Cash Register into an isolated POS Profile with zero pre-existing open shifts."""
		base = frappe.get_doc("POS Profile", POS_PROFILE)
		profile_name = f"_Test_P1C2_Profile_{uuid.uuid4().hex[:8]}"
		profile = frappe.copy_doc(base)
		profile.name = profile_name
		for row in profile.get("applicable_for_users") or []:
			row.default = 0
		profile.insert(ignore_permissions=True)
		self._pos_profiles.append(profile.name)
		return profile.name

	def _create_pos_sale(
		self,
		*,
		qty: int,
		posting_time: str,
		cashier: str,
		skip_auto_consolidate: bool,
		pos_profile: str = POS_PROFILE,
	):
		prev_user = frappe.session.user
		prev_skip = getattr(frappe.flags, "skip_pos_auto_consolidation", False)
		frappe.flags.skip_pos_auto_consolidation = skip_auto_consolidate
		try:
			sale = frappe.new_doc("POS Invoice")
			sale.company = COMPANY
			sale.customer = CUSTOMER
			sale.pos_profile = pos_profile
			sale.is_pos = 1
			sale.set_posting_time = 1
			sale.posting_date = "2026-10-20"
			sale.posting_time = posting_time
			sale.append(
				"items",
				{
					"item_code": self._item_code,
					"qty": qty,
					"rate": 100.0,
					"warehouse": WAREHOUSE,
				},
			)
			sale.set_missing_values()
			sale.calculate_taxes_and_totals()
			sale.set("payments", [])
			sale.append("payments", {"mode_of_payment": "Cash", "amount": sale.grand_total})
			frappe.set_user(cashier)
			sale.insert(ignore_permissions=True)
			sale.submit()
			self._pos_invoices.append(sale.name)
			return sale
		finally:
			frappe.set_user(prev_user)
			frappe.flags.skip_pos_auto_consolidation = prev_skip

	def _create_pos_return(
		self,
		against_sale_name: str,
		*,
		qty: int,
		posting_time: str,
		cashier: str,
		skip_auto_consolidate: bool,
	):
		prev_user = frappe.session.user
		prev_skip = getattr(frappe.flags, "skip_pos_auto_consolidation", False)
		frappe.flags.skip_pos_auto_consolidation = skip_auto_consolidate
		try:
			ret = make_sales_return(against_sale_name)
			ret.set_posting_time = 1
			ret.posting_date = "2026-10-20"
			ret.posting_time = posting_time
			ret.items[0].qty = -abs(qty)
			ret.write_off_amount = 0
			ret.change_amount = 0
			ret.set_missing_values()
			ret.calculate_taxes_and_totals()
			target_total = flt(ret.rounded_total or ret.grand_total)
			ret.set("payments", [])
			ret.paid_amount = 0
			ret.append("payments", {"mode_of_payment": "Cash", "amount": target_total})
			ret.paid_amount = target_total
			frappe.set_user(cashier)
			ret.insert(ignore_permissions=True)
			ret.submit()
			self._pos_invoices.append(ret.name)
			return ret
		finally:
			frappe.set_user(prev_user)
			frappe.flags.skip_pos_auto_consolidation = prev_skip

	def _build_shift(
		self,
		*,
		cashier: str = "Administrator",
		pos_profile: str = POS_PROFILE,
		realtime_sales_count: int = 0,
		unconsolidated_sales_count: int = 9,
		unconsolidated_returns_count: int = 2,
		returns_first_in_child_table: bool = True,
		submit_closing: bool = False,
	):
		opening = frappe.get_doc(
			{
				"doctype": "POS Opening Entry",
				"period_start_date": "2026-10-20 08:00:00",
				"posting_date": "2026-10-20",
				"company": COMPANY,
				"pos_profile": pos_profile,
				"user": cashier,
				"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0}],
			}
		)
		opening.insert(ignore_permissions=True)
		opening.submit()
		self._openings.append(opening.name)

		realtime_sales = []
		for i in range(realtime_sales_count):
			realtime_sales.append(
				self._create_pos_sale(
					qty=2,
					posting_time=f"08:{10 + i:02d}:00",
					cashier=cashier,
					skip_auto_consolidate=False,
					pos_profile=pos_profile,
				)
			)

		uncons_sales = []
		for i in range(unconsolidated_sales_count):
			uncons_sales.append(
				self._create_pos_sale(
					qty=3,
					posting_time=f"09:{i:02d}:00",
					cashier=cashier,
					skip_auto_consolidate=True,
					pos_profile=pos_profile,
				)
			)

		uncons_returns = []
		for i in range(unconsolidated_returns_count):
			target_sale = uncons_sales[i]
			uncons_returns.append(
				self._create_pos_return(
					target_sale.name,
					qty=1,
					posting_time=f"10:{i:02d}:00",
					cashier=cashier,
					skip_auto_consolidate=True,
				)
			)

		# Optionally put returns BEFORE sales in pos_transactions to prove ordering logic
		if returns_first_in_child_table:
			tx_docs = list(realtime_sales) + list(uncons_returns) + list(uncons_sales)
		else:
			tx_docs = list(realtime_sales) + list(uncons_sales) + list(uncons_returns)

		expected_cash = sum(flt(d.grand_total) for d in tx_docs)

		closing = frappe.get_doc(
			{
				"doctype": "POS Closing Entry",
				"period_start_date": "2026-10-20 08:00:00",
				"period_end_date": "2026-10-20 18:00:00",
				"posting_date": "2026-10-20",
				"posting_time": "17:30:00",
				"company": COMPANY,
				"pos_profile": pos_profile,
				"pos_opening_entry": opening.name,
				"user": cashier,
				"pos_transactions": [
					{
						"pos_invoice": d.name,
						"posting_date": d.posting_date,
						"customer": d.customer,
						"grand_total": d.grand_total,
						"is_return": d.is_return,
					}
					for d in tx_docs
				],
				"payment_reconciliation": [
					{
						"mode_of_payment": "Cash",
						"opening_amount": 0,
						"expected_amount": expected_cash,
						"closing_amount": expected_cash,
					}
				],
			}
		)
		# Submit/insert as Administrator (simulating manager closing cashier's shift)
		frappe.set_user("Administrator")
		closing.insert(ignore_permissions=True)
		self._closings.append(closing.name)
		if submit_closing:
			closing.submit()

		return opening, realtime_sales, uncons_sales, uncons_returns, closing

	# ------------------------------------------------------------------
	# 1. >=10 batch: enqueue_after_commit, 1:1 (no grouping), sales before returns,
	#    skips already-consolidated, per-invoice commit, cashier owner & accounting preserved
	# ------------------------------------------------------------------
	def test_01_batch_of_10_plus_enqueues_after_commit_only_and_uses_1to1_bg_workflow(self) -> None:
		opening, rt_sales, uncons_sales, uncons_returns, closing = self._build_shift(
			cashier=CASHIER_USER,
			realtime_sales_count=2,
			unconsolidated_sales_count=9,
			unconsolidated_returns_count=2,
			returns_first_in_child_table=True,
			submit_closing=False,
		)
		frappe.db.commit()

		# Record pre-existing real-time consolidated invoices and merge logs
		rt_si_by_pos = {
			d.name: frappe.db.get_value("POS Invoice", d.name, "consolidated_invoice") for d in rt_sales
		}
		for pos_name, si_name in rt_si_by_pos.items():
			self.assertTrue(si_name)
			ml_pce = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_invoice": si_name}, "pos_closing_entry")
			self.assertFalse(ml_pce)

		enqueued_calls: list[dict] = []

		def _capture_enqueue_call(q_self, func, *args, **kwargs):
			enqueued_calls.append({"queue_name": q_self.name, "func": func, "kwargs": kwargs})
			return None

		with (
			patch.object(RQQueue, "enqueue_call", _capture_enqueue_call),
			patch.object(
				ml_module,
				"consolidate_pos_invoices",
				side_effect=AssertionError("Grouped ERPNext consolidate_pos_invoices() must not be called"),
			),
			patch.object(
				ml_module,
				"create_merge_logs",
				side_effect=AssertionError("Grouped ERPNext create_merge_logs() must not be called"),
			),
			patch.object(frappe.db, "commit", wraps=frappe.db.commit) as commit_spy,
			patch.object(frappe.db, "rollback", wraps=frappe.db.rollback) as rollback_spy,
		):
			closing.submit()

			# Req #11: Job MUST NOT be pushed to Redis or executed BEFORE request commits
			self.assertEqual(len(enqueued_calls), 0)
			self.assertEqual(commit_spy.call_count, 0)
			self.assertEqual(rollback_spy.call_count, 0)

			# Closing Entry is Queued inside open tx; Opening Entry is ALREADY Closed inside same tx!
			self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "status"), "Queued")
			poe_queued = frappe.db.get_value(
				"POS Opening Entry", opening.name, ["status", "pos_closing_entry"], as_dict=True
			)
			self.assertEqual(poe_queued.status, "Closed")
			self.assertEqual(poe_queued.pos_closing_entry, closing.name)

		# Now commit request transaction -> after_commit pushes exactly 1 RQ job
		with patch.object(RQQueue, "enqueue_call", _capture_enqueue_call):
			frappe.db.commit()

		self.assertEqual(len(enqueued_calls), 1)
		job_call = enqueued_calls[0]
		self.assertTrue(job_call["queue_name"].endswith(":long"))
		rq_kwargs = job_call["kwargs"]
		self.assertEqual(rq_kwargs["timeout"], 10000)
		self.assertEqual(rq_kwargs["job_id"], f"{frappe.local.site}::pos_invoice_merge::{closing.name}")
		queue_args = rq_kwargs["kwargs"]
		self.assertEqual(
			queue_args["method"],
			"jahan_kodak.api.pos_consolidation.consolidate_closing_entry_1to1_bg",
		)
		# Only closing_entry_name string is passed — never a pickled Document object
		self.assertEqual(queue_args["kwargs"], {"closing_entry_name": closing.name})
		self.assertIsInstance(queue_args["kwargs"]["closing_entry_name"], str)

		# Execute the background worker as Administrator (proving cashier owner is still preserved!)
		processed_order: list[str] = []
		inner_commits_inside_helper: list[int] = []
		orig_helper = pc_module.consolidate_single_pos_invoice_in_tx

		def _spy_helper(pos_invoice_name, *args, **kwargs):
			processed_order.append(pos_invoice_name)
			before = commit_spy_bg.call_count
			res = orig_helper(pos_invoice_name, *args, **kwargs)
			inner_commits_inside_helper.append(commit_spy_bg.call_count - before)
			return res

		with (
			patch.object(
				ml_module,
				"consolidate_pos_invoices",
				side_effect=AssertionError("Grouped ERPNext consolidate_pos_invoices() must not be called"),
			),
			patch.object(
				ml_module,
				"create_merge_logs",
				side_effect=AssertionError("Grouped ERPNext create_merge_logs() must not be called"),
			),
			patch.object(
				POSOpeningEntry,
				"save",
				side_effect=AssertionError("Idempotent finalization must not redundantly save already-Closed Opening Entry"),
			),
			patch.object(frappe.db, "commit", wraps=frappe.db.commit) as commit_spy_bg,
			patch.object(pc_module, "consolidate_single_pos_invoice_in_tx", _spy_helper),
		):
			summary = consolidate_closing_entry_1to1_bg(closing.name)

		# Req #4: Only the 11 unconsolidated invoices were processed; the 2 real-time invoices were skipped
		self.assertEqual(len(processed_order), 11)
		for rt in rt_sales:
			self.assertNotIn(rt.name, processed_order)
			# Real-time invoice kept its original consolidated_invoice & pos_closing_entry = NULL
			self.assertEqual(
				frappe.db.get_value("POS Invoice", rt.name, "consolidated_invoice"),
				rt_si_by_pos[rt.name],
			)

		# Req #3: All 9 sales processed strictly BEFORE both returns (even though returns came first in table!)
		sale_names = {d.name for d in uncons_sales}
		ret_names = {d.name for d in uncons_returns}
		self.assertEqual(set(processed_order[:9]), sale_names)
		self.assertEqual(set(processed_order[9:]), ret_names)

		# Req #5: Shared helper performed 0 inner commits; worker committed once per invoice (11) + finalization (1)
		self.assertEqual(inner_commits_inside_helper, [0] * 11)
		self.assertEqual(commit_spy_bg.call_count, 12)
		self.assertEqual(summary["status"], "Submitted")
		self.assertEqual(len(summary["processed"]), 11)

		# Req #2: Zero customer-based grouping -> exactly 11 submitted Merge Logs linked to closing.name,
		# each referencing exactly 1 POS Invoice, producing 11 distinct Sales Invoices / Credit Notes!
		linked_mls = frappe.get_all(
			"POS Invoice Merge Log",
			filters={"pos_closing_entry": closing.name, "docstatus": 1},
			fields=["name", "owner", "company", "consolidated_invoice", "consolidated_credit_note"],
		)
		self.assertEqual(len(linked_mls), 11)

		distinct_si: set[str] = set()
		for ml in linked_mls:
			ref_cnt = frappe.db.count(
				"POS Invoice Reference",
				{"parent": ml.name, "parenttype": "POS Invoice Merge Log"},
			)
			self.assertEqual(ref_cnt, 1)
			# Req #12: Cashier ownership & company preserved
			self.assertEqual(ml.owner, CASHIER_USER)
			self.assertEqual(ml.company, COMPANY)
			si_name = ml.consolidated_invoice or ml.consolidated_credit_note
			self.assertTrue(si_name)
			distinct_si.add(si_name)
			si_owner = frappe.db.get_value("Sales Invoice", si_name, "owner")
			self.assertEqual(si_owner, CASHIER_USER)
			# Balanced GL entries for every consolidated Sales Invoice / Credit Note
			gl_totals = frappe.db.sql(
				"""
				SELECT ROUND(SUM(debit), 2), ROUND(SUM(credit), 2), COUNT(*)
				FROM `tabGL Entry`
				WHERE voucher_type = 'Sales Invoice' AND voucher_no = %s AND is_cancelled = 0
				""",
				(si_name,),
			)[0]
			self.assertGreater(gl_totals[2], 0)
			self.assertEqual(flt(gl_totals[0]), flt(gl_totals[1]))
			gle_owners = {
				r[0]
				for r in frappe.db.sql(
					"SELECT DISTINCT owner FROM `tabGL Entry` WHERE voucher_type = 'Sales Invoice' AND voucher_no = %s",
					(si_name,),
				)
			}
			self.assertEqual(gle_owners, {CASHIER_USER})
			sle_owners = {
				r[0]
				for r in frappe.db.sql(
					"SELECT DISTINCT owner FROM `tabStock Ledger Entry` WHERE voucher_type = 'Sales Invoice' AND voucher_no = %s",
					(si_name,),
				)
			}
			self.assertEqual(sle_owners, {CASHIER_USER})
		self.assertEqual(len(distinct_si), 11)

		# Verify each Credit Note links return_against -> its original sale's consolidated Sales Invoice
		for idx, ret_doc in enumerate(uncons_returns):
			ret_cn = frappe.db.get_value("POS Invoice", ret_doc.name, "consolidated_invoice")
			orig_si = frappe.db.get_value("POS Invoice", uncons_sales[idx].name, "consolidated_invoice")
			self.assertEqual(frappe.db.get_value("Sales Invoice", ret_cn, "return_against"), orig_si)

		# Closing Entry & Opening Entry finalized cleanly
		pce = frappe.db.get_value("POS Closing Entry", closing.name, ["docstatus", "status", "error_message"], as_dict=True)
		self.assertEqual(int(pce.docstatus), 1)
		self.assertEqual(pce.status, "Submitted")
		self.assertFalse(pce.error_message)
		poe = frappe.db.get_value("POS Opening Entry", opening.name, ["status", "pos_closing_entry"], as_dict=True)
		self.assertEqual(poe.status, "Closed")
		self.assertEqual(poe.pos_closing_entry, closing.name)

		# Exact stock balance: 100 - 2*2(rt) - 9*3(sales) + 2*1(returns) = 71.0
		self.assertEqual(
			flt(frappe.db.get_value("Bin", {"item_code": self._item_code, "warehouse": WAREHOUSE}, "actual_qty")),
			71.0,
		)

	# ------------------------------------------------------------------
	# 2. Request rollback prevents enqueue; duplicate submission is guarded safely
	# ------------------------------------------------------------------
	def test_02_enqueue_after_commit_cancelled_on_rollback_and_duplicate_job_protection(self) -> None:
		opening, _rt, _sales, _rets, closing = self._build_shift(
			cashier="Administrator",
			realtime_sales_count=0,
			unconsolidated_sales_count=10,
			unconsolidated_returns_count=0,
			submit_closing=False,
		)
		frappe.db.commit()

		enqueued_calls: list[dict] = []

		def _capture_enqueue_call(q_self, func, *args, **kwargs):
			enqueued_calls.append({"queue_name": q_self.name, "kwargs": kwargs})
			return None

		# Part A: Submit inside tx, then ROLLBACK -> job MUST NEVER be enqueued
		with patch.object(RQQueue, "enqueue_call", _capture_enqueue_call):
			closing.submit()
			self.assertEqual(len(enqueued_calls), 0)
			frappe.db.rollback()
		self.assertEqual(len(enqueued_calls), 0)
		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "docstatus"), 0)

		# Part B: Same-transaction duplicate enqueue attempt is deduplicated safely
		closing_fresh = frappe.get_doc("POS Closing Entry", closing.name)
		with patch.object(RQQueue, "enqueue_call", _capture_enqueue_call):
			closing_fresh.submit()
			# Second call before commit must return False and NOT schedule a second callback
			second_scheduled = enqueue_1to1_consolidation_for_closing(closing_fresh)
			self.assertFalse(second_scheduled)
			self.assertEqual(len(enqueued_calls), 0)
			frappe.db.commit()

		self.assertEqual(len(enqueued_calls), 1)

		# Part C: Active Redis RQ job (is_job_enqueued == True) blocks duplicate enqueue
		with (
			patch.object(pc_module, "is_job_enqueued", return_value=True),
			patch.object(RQQueue, "enqueue_call", _capture_enqueue_call),
		):
			third_scheduled = enqueue_1to1_consolidation_for_closing(closing_fresh)
			self.assertFalse(third_scheduled)
			frappe.db.commit()

		self.assertEqual(len(enqueued_calls), 1)

	# ------------------------------------------------------------------
	# 3. Option A partial failure: prior invoices stay committed, failed invoice rolls back,
	#    Closing Entry marked Failed with error_message, synchronous retry (<10 remaining) resumes!
	# ------------------------------------------------------------------
	def test_03_option_a_partial_failure_and_synchronous_retry_resume(self) -> None:
		opening, rt_sales, uncons_sales, uncons_returns, closing = self._build_shift(
			cashier="Administrator",
			realtime_sales_count=2,
			unconsolidated_sales_count=8,
			unconsolidated_returns_count=2,
			returns_first_in_child_table=True,
			submit_closing=False,
		)
		frappe.db.commit()

		with patch.object(RQQueue, "enqueue_call", return_value=None):
			closing.submit()
			frappe.db.commit()

		# Inject failure INSIDE POSInvoiceMergeLog.on_submit on the 6th unconsolidated sale
		# (so merge_log.save() already happened before raising — proving rollback undoes it!)
		failing_pos_inv = uncons_sales[5].name
		orig_ml_submit = POSInvoiceMergeLog.on_submit

		def _fail_on_sixth_ml(ml_self):
			if any(r.pos_invoice == failing_pos_inv for r in (ml_self.pos_invoices or [])):
				raise RuntimeError("Injected stock valuation error on invoice #6")
			return orig_ml_submit(ml_self)

		with patch.object(POSInvoiceMergeLog, "on_submit", _fail_on_sixth_ml):
			with self.assertRaisesRegex(RuntimeError, "Injected stock valuation error on invoice #6"):
				consolidate_closing_entry_1to1_bg(closing.name)

		# Req #6: First 5 sales remain durably committed & consolidated
		for i in range(5):
			si_name = frappe.db.get_value("POS Invoice", uncons_sales[i].name, "consolidated_invoice")
			self.assertTrue(si_name, msg=f"Sale #{i + 1} should remain committed")
			self.assertEqual(frappe.db.get_value("Sales Invoice", si_name, "docstatus"), 1)

		# Req #7: Failed 6th invoice rolled back cleanly (no consolidated_invoice, no orphan Merge Log!)
		self.assertFalse(frappe.db.get_value("POS Invoice", failing_pos_inv, "consolidated_invoice"))
		self.assertNotEqual(frappe.db.get_value("POS Invoice", failing_pos_inv, "status"), "Consolidated")
		orphan_mls = frappe.db.sql(
			"""
			SELECT COUNT(*)
			FROM `tabPOS Invoice Reference`
			WHERE pos_invoice = %s AND parenttype = 'POS Invoice Merge Log'
			""",
			(failing_pos_inv,),
		)[0][0]
		self.assertEqual(orphan_mls, 0)

		# Invoices #7..#8 and both returns are still unconsolidated
		for inv_doc in list(uncons_sales[6:]) + list(uncons_returns):
			self.assertFalse(frappe.db.get_value("POS Invoice", inv_doc.name, "consolidated_invoice"))

		# Req #8: Closing Entry is Failed with useful error_message containing failing invoice name;
		# Opening Entry stays Closed and linked to closing.name!
		pce_failed = frappe.db.get_value(
			"POS Closing Entry", closing.name, ["docstatus", "status", "error_message"], as_dict=True
		)
		self.assertEqual(int(pce_failed.docstatus), 1)
		self.assertEqual(pce_failed.status, "Failed")
		self.assertIn(failing_pos_inv, pce_failed.error_message or "")
		self.assertIn("Injected stock valuation error on invoice #6", pce_failed.error_message or "")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening.name, "status"), "Closed")
		self.assertEqual(
			frappe.db.get_value("POS Opening Entry", opening.name, "pos_closing_entry"),
			closing.name,
		)

		# Stock reflects ONLY 2 real-time sales (-4) + 5 committed sales (-15) = 81.0
		self.assertEqual(
			flt(frappe.db.get_value("Bin", {"item_code": self._item_code, "warehouse": WAREHOUSE}, "actual_qty")),
			81.0,
		)

		# Now retry() -> only 5 unconsolidated invoices remain (<10) -> runs SYNCHRONOUSLY in caller tx!
		retried_order: list[str] = []
		orig_helper = pc_module.consolidate_single_pos_invoice_in_tx

		def _spy_retry_helper(pos_invoice_name, *args, **kwargs):
			retried_order.append(pos_invoice_name)
			return orig_helper(pos_invoice_name, *args, **kwargs)

		closing_doc = frappe.get_doc("POS Closing Entry", closing.name)
		with (
			patch.object(
				RQQueue,
				"enqueue_call",
				side_effect=AssertionError("Must not enqueue background job when <10 invoices remain"),
			),
			patch.object(
				ml_module,
				"consolidate_pos_invoices",
				side_effect=AssertionError("Grouped consolidate_pos_invoices() must not be called"),
			),
			patch.object(
				ml_module,
				"create_merge_logs",
				side_effect=AssertionError("Grouped create_merge_logs() must not be called"),
			),
			patch.object(
				POSOpeningEntry,
				"save",
				side_effect=AssertionError("Idempotent retry must not redundantly save already-Closed Opening Entry"),
			),
			patch.object(pc_module, "consolidate_single_pos_invoice_in_tx", _spy_retry_helper),
			patch.object(
				frappe.db, "commit", wraps=frappe.db.commit
			) as retry_commit_spy,
			patch.object(
				frappe.db, "rollback", wraps=frappe.db.rollback
			) as retry_rollback_spy,
		):
			# Note: also patch realtime_pos reference to helper so synchronous retry spy captures it
			with patch(
				"jahan_kodak.api.realtime_pos.consolidate_single_pos_invoice_in_tx",
				_spy_retry_helper,
			):
				closing_doc.retry()
			# Caller owns transaction on synchronous retry
			self.assertEqual(retry_commit_spy.call_count, 0)
			self.assertEqual(retry_rollback_spy.call_count, 0)

		frappe.db.commit()

		# Req #9, #15, #16: Only the 5 remaining invoices ran (sales before returns);
		# real-time invoices and first 5 committed sales were skipped!
		expected_remaining = [
			uncons_sales[5].name,
			uncons_sales[6].name,
			uncons_sales[7].name,
			uncons_returns[0].name,
			uncons_returns[1].name,
		]
		self.assertEqual(retried_order, expected_remaining)

		# Req #20: Closing Entry restored to Submitted, error_message cleared, Opening Entry Closed
		pce_ok = frappe.db.get_value(
			"POS Closing Entry", closing.name, ["docstatus", "status", "error_message"], as_dict=True
		)
		self.assertEqual(int(pce_ok.docstatus), 1)
		self.assertEqual(pce_ok.status, "Submitted")
		self.assertFalse(pce_ok.error_message)
		poe_ok = frappe.db.get_value(
			"POS Opening Entry", opening.name, ["status", "pos_closing_entry"], as_dict=True
		)
		self.assertEqual(poe_ok.status, "Closed")
		self.assertEqual(poe_ok.pos_closing_entry, closing.name)

		# Total 10 closing-linked 1:1 merge logs; final Bin = 100 - 2*2(rt) - 8*3(sales) + 2*1(returns) = 74.0
		self.assertEqual(
			frappe.db.count("POS Invoice Merge Log", {"pos_closing_entry": closing.name, "docstatus": 1}),
			10,
		)
		self.assertEqual(
			flt(frappe.db.get_value("Bin", {"item_code": self._item_code, "warehouse": WAREHOUSE}, "actual_qty")),
			74.0,
		)

	# ------------------------------------------------------------------
	# 4. Retry with >=10 remaining invoices re-enqueues background worker and finishes cleanly
	# ------------------------------------------------------------------
	def test_04_retry_enqueues_bg_worker_for_10_or_more_remaining_invoices(self) -> None:
		opening, _rt, uncons_sales, uncons_returns, closing = self._build_shift(
			cashier="Administrator",
			realtime_sales_count=0,
			unconsolidated_sales_count=10,
			unconsolidated_returns_count=2,
			returns_first_in_child_table=False,
			submit_closing=False,
		)
		frappe.db.commit()

		with patch.object(RQQueue, "enqueue_call", return_value=None):
			closing.submit()
			frappe.db.commit()

		# Fail on 2nd sale -> 1 committed, 11 remaining (>=10!)
		failing_name = uncons_sales[1].name
		orig_helper = pc_module.consolidate_single_pos_invoice_in_tx

		def _fail_on_second(pos_invoice_name, *args, **kwargs):
			if pos_invoice_name == failing_name:
				raise RuntimeError("Transient error on invoice #2")
			return orig_helper(pos_invoice_name, *args, **kwargs)

		with patch.object(pc_module, "consolidate_single_pos_invoice_in_tx", _fail_on_second):
			with self.assertRaisesRegex(RuntimeError, "Transient error on invoice #2"):
				consolidate_closing_entry_1to1_bg(closing.name)

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "status"), "Failed")
		self.assertTrue(frappe.db.get_value("POS Invoice", uncons_sales[0].name, "consolidated_invoice"))

		# Retry with 11 remaining -> must enqueue background worker (enqueue_after_commit=True)
		enqueued_calls: list[dict] = []

		def _capture_enqueue_call(q_self, func, *args, **kwargs):
			enqueued_calls.append({"queue_name": q_self.name, "kwargs": kwargs})
			return None

		closing_doc = frappe.get_doc("POS Closing Entry", closing.name)
		with (
			patch.object(RQQueue, "enqueue_call", _capture_enqueue_call),
			patch.object(
				ml_module,
				"consolidate_pos_invoices",
				side_effect=AssertionError("Grouped consolidate_pos_invoices() must not be called"),
			),
			patch.object(
				ml_module,
				"create_merge_logs",
				side_effect=AssertionError("Grouped create_merge_logs() must not be called"),
			),
		):
			closing_doc.retry()
			# Not enqueued yet before commit
			self.assertEqual(len(enqueued_calls), 0)
			self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "status"), "Queued")
			self.assertFalse(frappe.db.get_value("POS Closing Entry", closing.name, "error_message"))
			frappe.db.commit()

		self.assertEqual(len(enqueued_calls), 1)
		self.assertEqual(
			enqueued_calls[0]["kwargs"]["kwargs"]["kwargs"],
			{"closing_entry_name": closing.name},
		)

		# Worker finishes remaining 11 invoices (skipping already-consolidated #1)
		summary = consolidate_closing_entry_1to1_bg(closing.name)
		self.assertEqual(summary["status"], "Submitted")
		self.assertEqual(len(summary["processed"]), 11)
		self.assertNotIn(uncons_sales[0].name, summary["processed"])

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "status"), "Submitted")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening.name, "status"), "Closed")
		self.assertEqual(
			frappe.db.count("POS Invoice Merge Log", {"pos_closing_entry": closing.name, "docstatus": 1}),
			12,
		)

	# ------------------------------------------------------------------
	# 5. Retry rejects Cancelled, Submitted (non-Failed), Queued, and Draft states cleanly
	# ------------------------------------------------------------------
	def test_05_retry_rejects_invalid_states_without_mutating_db(self) -> None:
		# A. Draft closing entry -> rejected
		opening_d, _rt, _s, _r, closing_draft = self._build_shift(
			unconsolidated_sales_count=1,
			unconsolidated_returns_count=0,
			submit_closing=False,
		)
		frappe.db.commit()

		with (
			patch.object(RQQueue, "enqueue_call", side_effect=AssertionError("Must not enqueue")),
			patch.object(
				ml_module, "consolidate_pos_invoices", side_effect=AssertionError("Must not group")
			),
		):
			with self.assertRaisesRegex(frappe.ValidationError, "Only submitted POS Closing Entries"):
				frappe.get_doc("POS Closing Entry", closing_draft.name).retry()

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_draft.name, "docstatus"), 0)
		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_draft.name, "status"), "Draft")

		# B. Submitted (non-Failed) closing entry -> rejected
		closing_draft.submit()
		frappe.db.commit()
		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_draft.name, "status"), "Submitted")

		with (
			patch.object(RQQueue, "enqueue_call", side_effect=AssertionError("Must not enqueue")),
			patch.object(
				ml_module, "consolidate_pos_invoices", side_effect=AssertionError("Must not group")
			),
		):
			with self.assertRaisesRegex(frappe.ValidationError, "Only Failed closing entries can be retried"):
				frappe.get_doc("POS Closing Entry", closing_draft.name).retry()

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_draft.name, "status"), "Submitted")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening_d.name, "status"), "Closed")

		# C. Cancelled closing entry -> rejected
		frappe.get_doc("POS Closing Entry", closing_draft.name).cancel()
		frappe.db.commit()
		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_draft.name, "docstatus"), 2)

		with (
			patch.object(RQQueue, "enqueue_call", side_effect=AssertionError("Must not enqueue")),
			patch.object(
				ml_module, "consolidate_pos_invoices", side_effect=AssertionError("Must not group")
			),
		):
			with self.assertRaisesRegex(frappe.ValidationError, "Cannot retry a cancelled POS Closing Entry"):
				frappe.get_doc("POS Closing Entry", closing_draft.name).retry()

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_draft.name, "docstatus"), 2)
		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_draft.name, "status"), "Cancelled")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening_d.name, "status"), "Open")

		# D. Queued closing entry (docstatus=1, status='Queued') -> rejected
		opening_q, _rt2, _s2, _r2, closing_q = self._build_shift(
			unconsolidated_sales_count=10,
			unconsolidated_returns_count=0,
			submit_closing=False,
		)
		with patch.object(RQQueue, "enqueue_call", return_value=None):
			closing_q.submit()
			frappe.db.commit()

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_q.name, "status"), "Queued")
		with (
			patch.object(RQQueue, "enqueue_call", side_effect=AssertionError("Must not enqueue")),
			patch.object(
				ml_module, "consolidate_pos_invoices", side_effect=AssertionError("Must not group")
			),
		):
			with self.assertRaisesRegex(frappe.ValidationError, "Only Failed closing entries can be retried"):
				frappe.get_doc("POS Closing Entry", closing_q.name).retry()

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_q.name, "status"), "Queued")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening_q.name, "status"), "Closed")
		self.assertEqual(
			frappe.db.get_value("POS Opening Entry", opening_q.name, "pos_closing_entry"),
			closing_q.name,
		)

	# ------------------------------------------------------------------
	# 6. Failed synchronous retry preserves recoverable Failed state and Closed opening entry
	# ------------------------------------------------------------------
	def test_06_failed_synchronous_retry_preserves_recoverable_state_and_opening_entry(self) -> None:
		opening, _rt, uncons_sales, uncons_returns, closing = self._build_shift(
			cashier="Administrator",
			realtime_sales_count=0,
			unconsolidated_sales_count=2,
			unconsolidated_returns_count=1,
			submit_closing=False,
		)
		# Put closing entry into Submitted + Failed state with all 3 invoices still unconsolidated
		# (simulating a previously failed closing entry with <10 remaining invoices)
		frappe.db.commit()
		with patch("jahan_kodak.api.realtime_pos.enqueue_1to1_consolidation_for_closing"):
			with patch("jahan_kodak.api.realtime_pos.CLOSING_BG_CONSOLIDATION_THRESHOLD", 1):
				closing.submit()
		frappe.db.sql(
			"UPDATE `tabPOS Closing Entry` SET `status` = 'Failed', `error_message` = 'Prior failure' WHERE `name` = %s",
			(closing.name,),
		)
		frappe.db.commit()

		# Opening Entry was immediately Closed on submit and stays Closed while Failed
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening.name, "status"), "Closed")
		self.assertEqual(
			frappe.db.get_value("POS Opening Entry", opening.name, "pos_closing_entry"),
			closing.name,
		)

		# Inject failure on 2nd sale during synchronous retry inside strict_sync_transaction
		failing_sale = uncons_sales[1].name
		orig_helper = consolidate_single_pos_invoice_in_tx

		def _fail_second_in_retry(pos_invoice_name, *args, **kwargs):
			if pos_invoice_name == failing_sale:
				raise RuntimeError("Retry failure on second invoice")
			return orig_helper(pos_invoice_name, *args, **kwargs)

		with (
			patch("jahan_kodak.api.realtime_pos.consolidate_single_pos_invoice_in_tx", _fail_second_in_retry),
			patch.object(
				ml_module, "consolidate_pos_invoices", side_effect=AssertionError("Must not group")
			),
		):
			with self.assertRaisesRegex(RuntimeError, "Retry failure on second invoice"):
				with strict_sync_transaction(forbid_inner_commit=True):
					frappe.get_doc("POS Closing Entry", closing.name).retry()

		# Outer rollback kept Closing Entry cleanly in recoverable Failed state & Opening Entry Closed!
		pce_after = frappe.db.get_value(
			"POS Closing Entry", closing.name, ["docstatus", "status", "error_message"], as_dict=True
		)
		self.assertEqual(int(pce_after.docstatus), 1)
		self.assertEqual(pce_after.status, "Failed")
		self.assertEqual(pce_after.error_message, "Prior failure")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening.name, "status"), "Closed")
		self.assertEqual(
			frappe.db.get_value("POS Opening Entry", opening.name, "pos_closing_entry"),
			closing.name,
		)
		# Even the 1st invoice in the failed synchronous retry rolled back cleanly
		self.assertEqual(
			frappe.db.count("POS Invoice Merge Log", {"pos_closing_entry": closing.name}),
			0,
		)

		# Subsequent clean retry inside strict_sync_transaction succeeds completely and does not reopen Opening Entry!
		with strict_sync_transaction(forbid_inner_commit=True):
			frappe.get_doc("POS Closing Entry", closing.name).retry()

		pce_done = frappe.db.get_value(
			"POS Closing Entry", closing.name, ["docstatus", "status", "error_message"], as_dict=True
		)
		self.assertEqual(int(pce_done.docstatus), 1)
		self.assertEqual(pce_done.status, "Submitted")
		self.assertFalse(pce_done.error_message)
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening.name, "status"), "Closed")
		self.assertEqual(
			frappe.db.get_value("POS Opening Entry", opening.name, "pos_closing_entry"),
			closing.name,
		)
		self.assertEqual(
			frappe.db.count("POS Invoice Merge Log", {"pos_closing_entry": closing.name, "docstatus": 1}),
			3,
		)

	# ------------------------------------------------------------------
	# 7. Real Frappe RQ execute_job() wrapper preserves committed invoices, Failed status & Closed opening
	# ------------------------------------------------------------------
	def test_07_execute_job_wrapper_preserves_committed_progress_and_failed_status(self) -> None:
		opening, _rt, uncons_sales, _rets, closing = self._build_shift(
			cashier="Administrator",
			realtime_sales_count=0,
			unconsolidated_sales_count=10,
			unconsolidated_returns_count=0,
			submit_closing=False,
		)
		with patch.object(RQQueue, "enqueue_call", return_value=None):
			closing.submit()
			frappe.db.commit()

		failing_name = uncons_sales[3].name
		orig_helper = pc_module.consolidate_single_pos_invoice_in_tx

		def _fail_fourth(pos_invoice_name, *args, **kwargs):
			if pos_invoice_name == failing_name:
				raise RuntimeError("Worker wrapper injected error on #4")
			return orig_helper(pos_invoice_name, *args, **kwargs)

		with patch.object(pc_module, "consolidate_single_pos_invoice_in_tx", _fail_fourth):
			with self.assertRaisesRegex(RuntimeError, "Worker wrapper injected error on #4"):
				execute_job(
					site=frappe.local.site,
					method="jahan_kodak.api.pos_consolidation.consolidate_closing_entry_1to1_bg",
					event="processing_merge_logs",
					job_name="consolidate_closing_entry_1to1_bg",
					kwargs={"closing_entry_name": closing.name},
					user="Administrator",
					is_async=False,
				)

		# Even after execute_job()'s except: frappe.db.rollback(), invoices #1..#3, Failed status & Closed opening survive!
		for i in range(3):
			self.assertTrue(frappe.db.get_value("POS Invoice", uncons_sales[i].name, "consolidated_invoice"))
		self.assertFalse(frappe.db.get_value("POS Invoice", failing_name, "consolidated_invoice"))

		pce = frappe.db.get_value(
			"POS Closing Entry", closing.name, ["docstatus", "status", "error_message"], as_dict=True
		)
		self.assertEqual(int(pce.docstatus), 1)
		self.assertEqual(pce.status, "Failed")
		self.assertIn(failing_name, pce.error_message or "")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening.name, "status"), "Closed")
		self.assertEqual(
			frappe.db.get_value("POS Opening Entry", opening.name, "pos_closing_entry"),
			closing.name,
		)

	# ------------------------------------------------------------------
	# 8. Closed Opening Entry blocks duplicate Closing Entry & new POS Invoice while Queued/Failed;
	#    defense-in-depth blocks duplicate even if Opening status tampered; cancel reopens Opening Entry!
	# ------------------------------------------------------------------
	def test_08_closed_opening_blocks_duplicate_closing_and_pos_invoice_and_cancel_reopens(self) -> None:
		profile_name = self._create_disposable_pos_profile()
		opening, _rt, uncons_sales, _rets, closing = self._build_shift(
			cashier="Administrator",
			pos_profile=profile_name,
			realtime_sales_count=0,
			unconsolidated_sales_count=10,
			unconsolidated_returns_count=0,
			submit_closing=False,
		)
		frappe.db.commit()

		# Submit >=10 closing -> Closing Entry Queued, Opening Entry immediately Closed
		with patch.object(RQQueue, "enqueue_call", return_value=None):
			closing.submit()
			frappe.db.commit()

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "status"), "Queued")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening.name, "status"), "Closed")
		self.assertEqual(
			frappe.db.get_value("POS Opening Entry", opening.name, "pos_closing_entry"),
			closing.name,
		)

		# POS frontend check_opening_entry() must NOT return this closed Opening Entry
		open_vouchers = check_opening_entry("Administrator")
		self.assertNotIn(opening.name, [v["name"] for v in open_vouchers])

		# Attempting a second POS Closing Entry against the same Opening Entry MUST fail
		dup_closing = frappe.get_doc(
			{
				"doctype": "POS Closing Entry",
				"period_start_date": "2026-10-20 08:00:00",
				"period_end_date": "2026-10-20 18:00:00",
				"posting_date": "2026-10-20",
				"posting_time": "17:35:00",
				"company": COMPANY,
				"pos_profile": profile_name,
				"pos_opening_entry": opening.name,
				"user": "Administrator",
				"pos_transactions": [
					{
						"pos_invoice": uncons_sales[0].name,
						"posting_date": uncons_sales[0].posting_date,
						"customer": uncons_sales[0].customer,
						"grand_total": uncons_sales[0].grand_total,
						"is_return": 0,
					}
				],
				"payment_reconciliation": [
					{"mode_of_payment": "Cash", "opening_amount": 0, "expected_amount": 300.0, "closing_amount": 300.0}
				],
			}
		)
		with self.assertRaisesRegex(frappe.ValidationError, "Selected POS Opening Entry should be open"):
			dup_closing.insert(ignore_permissions=True)
		frappe.db.rollback()

		# Attempting a new POS Invoice against this POS Profile MUST fail while Queued
		with self.assertRaisesRegex(frappe.ValidationError, "No open POS Opening Entry found"):
			self._create_pos_sale(
				qty=1,
				posting_time="17:40:00",
				cashier="Administrator",
				skip_auto_consolidate=True,
				pos_profile=profile_name,
			)
		frappe.db.rollback()

		# Simulate partial background failure (3 committed, #4 fails -> Closing Entry Failed)
		failing_name = uncons_sales[3].name
		orig_helper = pc_module.consolidate_single_pos_invoice_in_tx

		def _fail_fourth(pos_invoice_name, *args, **kwargs):
			if pos_invoice_name == failing_name:
				raise RuntimeError("Simulated failure #4")
			return orig_helper(pos_invoice_name, *args, **kwargs)

		with patch.object(pc_module, "consolidate_single_pos_invoice_in_tx", _fail_fourth):
			with self.assertRaisesRegex(RuntimeError, "Simulated failure #4"):
				consolidate_closing_entry_1to1_bg(closing.name)

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "status"), "Failed")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening.name, "status"), "Closed")

		# Still cannot submit a new POS Invoice while Failed
		with self.assertRaisesRegex(frappe.ValidationError, "No open POS Opening Entry found"):
			self._create_pos_sale(
				qty=1,
				posting_time="17:45:00",
				cashier="Administrator",
				skip_auto_consolidate=True,
				pos_profile=profile_name,
			)
		frappe.db.rollback()

		# Defense-in-depth: even if Opening Entry status were manually tampered back to Open,
		# validate_no_duplicate_closing_entry() STILL blocks a second Closing Entry!
		frappe.db.sql(
			"UPDATE `tabPOS Opening Entry` SET `status` = 'Open', `pos_closing_entry` = NULL WHERE `name` = %s",
			(opening.name,),
		)
		frappe.db.commit()
		try:
			with self.assertRaisesRegex(frappe.ValidationError, "already referenced by submitted POS Closing Entry"):
				dup_closing.insert(ignore_permissions=True)
			frappe.db.rollback()
		finally:
			frappe.db.sql(
				"UPDATE `tabPOS Opening Entry` SET `status` = 'Closed', `pos_closing_entry` = %s WHERE `name` = %s",
				(closing.name, opening.name),
			)
			frappe.db.commit()

		# Now cancel the Failed Closing Entry via Phase 1C.1 on_cancel() -> cancels the 3 committed merge logs
		# AND reopens the Opening Entry cleanly!
		frappe.get_doc("POS Closing Entry", closing.name).cancel()
		frappe.db.commit()

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "docstatus"), 2)
		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "status"), "Cancelled")
		self.assertEqual(
			frappe.db.count("POS Invoice Merge Log", {"pos_closing_entry": closing.name, "docstatus": 1}),
			0,
		)
		poe_reopened = frappe.db.get_value(
			"POS Opening Entry", opening.name, ["status", "pos_closing_entry"], as_dict=True
		)
		self.assertEqual(poe_reopened.status, "Open")
		self.assertFalse(poe_reopened.pos_closing_entry)

		# Now that Opening Entry is reopened, submitting a new POS Invoice succeeds again!
		post_reopen_sale = self._create_pos_sale(
			qty=1,
			posting_time="17:50:00",
			cashier="Administrator",
			skip_auto_consolidate=True,
			pos_profile=profile_name,
		)
		self.assertEqual(post_reopen_sale.docstatus, 1)
		frappe.db.commit()

	# ------------------------------------------------------------------
	# 9. Failed Closing Entry submission (<10 and >=10) rolls back Opening Entry cleanly to Open
	# ------------------------------------------------------------------
	def test_09_failed_closing_submission_rolls_back_opening_entry_update(self) -> None:
		# Part A: Synchronous (<10) closing fails mid-consolidation -> Opening Entry stays Open
		opening_a, _rt_a, uncons_a, _rets_a, closing_a = self._build_shift(
			cashier="Administrator",
			realtime_sales_count=0,
			unconsolidated_sales_count=2,
			unconsolidated_returns_count=0,
			submit_closing=False,
		)
		frappe.db.commit()

		with patch(
			"jahan_kodak.api.realtime_pos.consolidate_single_pos_invoice_in_tx",
			side_effect=RuntimeError("Injected <10 submit failure"),
		):
			with self.assertRaisesRegex(RuntimeError, "Injected <10 submit failure"):
				with strict_sync_transaction(forbid_inner_commit=True):
					frappe.get_doc("POS Closing Entry", closing_a.name).submit()

		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_a.name, "docstatus"), 0)
		poe_a = frappe.db.get_value(
			"POS Opening Entry", opening_a.name, ["status", "pos_closing_entry"], as_dict=True
		)
		self.assertEqual(poe_a.status, "Open")
		self.assertFalse(poe_a.pos_closing_entry)

		# Part B: Background (>=10) closing fails AFTER ensure_opening_entry_closed_in_tx() ran ->
		# rollback restores Opening Entry to Open AND cancels after_commit RQ enqueue!
		opening_b, _rt_b, _uncons_b, _rets_b, closing_b = self._build_shift(
			cashier="Administrator",
			realtime_sales_count=0,
			unconsolidated_sales_count=10,
			unconsolidated_returns_count=0,
			submit_closing=False,
		)
		frappe.db.commit()

		enqueued_calls: list[dict] = []

		def _capture_enqueue(q_self, func, *args, **kwargs):
			enqueued_calls.append({"kwargs": kwargs})
			return None

		with patch.object(RQQueue, "enqueue_call", _capture_enqueue):
			with self.assertRaisesRegex(RuntimeError, "Injected post-close failure before commit"):
				with strict_sync_transaction(forbid_inner_commit=True):
					doc_b = frappe.get_doc("POS Closing Entry", closing_b.name)
					doc_b.submit()
					# Confirm Opening Entry WAS updated to Closed inside the open tx...
					self.assertEqual(
						frappe.db.get_value("POS Opening Entry", opening_b.name, "status"),
						"Closed",
					)
					# ...then abort before commit!
					raise RuntimeError("Injected post-close failure before commit")

		# After rollback: Opening Entry is back to Open, Closing Entry is Draft, 0 RQ jobs enqueued!
		self.assertEqual(len(enqueued_calls), 0)
		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing_b.name, "docstatus"), 0)
		poe_b = frappe.db.get_value(
			"POS Opening Entry", opening_b.name, ["status", "pos_closing_entry"], as_dict=True
		)
		self.assertEqual(poe_b.status, "Open")
		self.assertFalse(poe_b.pos_closing_entry)

	# ------------------------------------------------------------------
	# 10. Real two-connection concurrent Closing Entry submission serialized by Opening Entry FOR UPDATE
	# ------------------------------------------------------------------
	def test_10_concurrent_closing_submissions_serialized_by_opening_entry_row_lock(self) -> None:
		profile_name = self._create_disposable_pos_profile()
		opening, rt_sales, _u_sales, _u_rets, closing_a = self._build_shift(
			cashier="Administrator",
			pos_profile=profile_name,
			realtime_sales_count=1,
			unconsolidated_sales_count=0,
			unconsolidated_returns_count=0,
			submit_closing=False,
		)

		# Create a second Draft POS Closing Entry referencing the EXACT same Opening Entry
		closing_b = frappe.copy_doc(closing_a)
		closing_b.posting_time = "17:35:00"
		closing_b.insert(ignore_permissions=True)
		self._closings.append(closing_b.name)
		frappe.db.commit()

		barrier = threading.Barrier(2, timeout=15)
		results: dict[str, tuple[str, str | None]] = {}
		site_name = frappe.local.site
		self.assertEqual(site_name, "development.localhost")

		def _worker_submit(closing_name: str, hold_seconds: float) -> None:
			frappe.init(site=site_name)
			frappe.connect()
			try:
				frappe.set_user("Administrator")
				frappe.flags.is_syncing = True
				doc = frappe.get_doc("POS Closing Entry", closing_name)
				barrier.wait()
				doc.submit()
				if hold_seconds > 0:
					time.sleep(hold_seconds)
				frappe.db.commit()
				results[closing_name] = ("ok", None)
			except Exception as exc:
				frappe.db.rollback()
				results[closing_name] = ("error", f"{exc.__class__.__name__}: {exc}")
			finally:
				frappe.destroy()

		t1 = threading.Thread(target=_worker_submit, args=(closing_a.name, 0.35))
		t2 = threading.Thread(target=_worker_submit, args=(closing_b.name, 0.0))
		t1.start()
		t2.start()
		t1.join(timeout=30)
		t2.join(timeout=30)
		self.assertFalse(t1.is_alive())
		self.assertFalse(t2.is_alive())

		# Refresh main test connection's MVCC snapshot to observe committed thread results
		frappe.db.rollback()

		winners = [name for name, (outcome, _err) in results.items() if outcome == "ok"]
		losers = [(name, err) for name, (outcome, err) in results.items() if outcome == "error"]

		# Exactly ONE closing entry succeeded and ONE failed cleanly with ValidationError (no deadlock!)
		self.assertEqual(len(winners), 1, msg=f"Unexpected concurrent results: {results}")
		self.assertEqual(len(losers), 1, msg=f"Unexpected concurrent results: {results}")
		winner_name = winners[0]
		loser_name, loser_err = losers[0]
		self.assertIn("ValidationError", loser_err or "")

		# DB confirms single winner submitted, loser still Draft, Opening Entry Closed for winner only
		self.assertEqual(frappe.db.get_value("POS Closing Entry", winner_name, "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("POS Closing Entry", loser_name, "docstatus"), 0)
		poe_final = frappe.db.get_value(
			"POS Opening Entry", opening.name, ["status", "pos_closing_entry"], as_dict=True
		)
		self.assertEqual(poe_final.status, "Closed")
		self.assertEqual(poe_final.pos_closing_entry, winner_name)

