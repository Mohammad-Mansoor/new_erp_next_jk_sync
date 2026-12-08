"""Isolated Phase 1C.1 tests for deterministic, no-commit POS Closing Entry cancellation.

Verifies ``CustomPOSClosingEntry.on_cancel()`` and ``cancel_closing_entry_merge_logs_in_tx()``
through real Frappe/ERPNext document lifecycles (``doc.cancel()`` and
``frappe.desk.form.save.cancel()``) on ``development.localhost`` without leaving any test
records behind.
"""

from __future__ import annotations

import uuid
from datetime import timedelta
from unittest.mock import patch

import frappe
from frappe.desk.form.save import cancel as desk_cancel
from frappe.model.document import Document
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt, get_datetime

from erpnext.accounts.doctype.pos_invoice.pos_invoice import make_sales_return
from erpnext.accounts.doctype.pos_invoice_merge_log import pos_invoice_merge_log as ml_module
from erpnext.accounts.doctype.pos_invoice_merge_log.pos_invoice_merge_log import (
	POSInvoiceMergeLog,
)
from erpnext.accounts.doctype.sales_invoice.sales_invoice import SalesInvoice
from jahan_kodak.api.pos_consolidation import get_submitted_merge_logs_for_closing_entry
from jk_sync.db.tx import strict_sync_transaction

POS_PROFILE = "Kabul Cash Register"
COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
WAREHOUSE = "Kabul Center - JK"


class TestPhase1CClosingCancellation(FrappeTestCase):
	"""Every test uses a unique disposable Item and cleans up all committed test records in tearDown."""

	def setUp(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = True
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.db.rollback()

		self._item_code = f"_Test_P1C_Cancel_{uuid.uuid4().hex[:8]}"
		self._openings: list[str] = []
		self._closings: list[str] = []
		self._pos_invoices: list[str] = []
		self._merge_logs: list[str] = []
		self._sales_invoices: list[str] = []
		self._stock_entries: list[str] = []

		# Create disposable stock item + opening stock receipt (qty=10, rate=100)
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
						"qty": 10,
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

		# Discover any merge logs / sales invoices created for our disposable POS Invoices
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

		# Delete ONLY our isolated test vouchers and ledgers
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

		# Clean up disposable Item and its Bin / Item Default / Version rows
		frappe.db.sql("DELETE FROM `tabBin` WHERE `item_code` = %s", (self._item_code,))
		frappe.db.sql("DELETE FROM `tabItem Default` WHERE `parent` = %s", (self._item_code,))
		frappe.db.sql("DELETE FROM `tabUOM Conversion Detail` WHERE `parent` = %s", (self._item_code,))
		frappe.db.sql("DELETE FROM `tabItem` WHERE `name` = %s", (self._item_code,))
		if all_vouchers:
			frappe.db.sql("DELETE FROM `tabVersion` WHERE `docname` IN %s", (tuple(all_vouchers),))
			frappe.db.sql("DELETE FROM `tabComment` WHERE `reference_name` IN %s", (tuple(all_vouchers),))
		frappe.db.commit()

	def _create_shift_with_sale_and_return(self, *, skip_auto_consolidate: bool):
		opening = frappe.get_doc(
			{
				"doctype": "POS Opening Entry",
				"period_start_date": "2026-10-20 08:00:00",
				"posting_date": "2026-10-20",
				"company": COMPANY,
				"pos_profile": POS_PROFILE,
				"user": "Administrator",
				"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0}],
			}
		)
		opening.insert(ignore_permissions=True)
		opening.submit()
		self._openings.append(opening.name)

		frappe.flags.skip_pos_auto_consolidation = skip_auto_consolidate
		try:
			sale = frappe.new_doc("POS Invoice")
			sale.company = COMPANY
			sale.customer = CUSTOMER
			sale.pos_profile = POS_PROFILE
			sale.is_pos = 1
			sale.set_posting_time = 1
			sale.posting_date = "2026-10-20"
			sale.posting_time = "09:00:00"
			sale.append(
				"items",
				{
					"item_code": self._item_code,
					"qty": 3,
					"rate": 100.0,
					"warehouse": WAREHOUSE,
				},
			)
			sale.set_missing_values()
			sale.calculate_taxes_and_totals()
			sale.set("payments", [])
			sale.append("payments", {"mode_of_payment": "Cash", "amount": sale.grand_total})
			sale.insert(ignore_permissions=True)
			sale.submit()
			self._pos_invoices.append(sale.name)

			ret = make_sales_return(sale.name)
			ret.set_posting_time = 1
			ret.posting_date = "2026-10-20"
			ret.posting_time = "09:30:00"
			ret.items[0].qty = -1
			ret.write_off_amount = 0
			ret.change_amount = 0
			ret.set_missing_values()
			ret.calculate_taxes_and_totals()
			target_total = flt(ret.rounded_total or ret.grand_total)
			ret.set("payments", [])
			ret.paid_amount = 0
			ret.append("payments", {"mode_of_payment": "Cash", "amount": target_total})
			ret.paid_amount = target_total
			ret.insert(ignore_permissions=True)
			ret.submit()
			self._pos_invoices.append(ret.name)
		finally:
			frappe.flags.skip_pos_auto_consolidation = False

		closing = frappe.get_doc(
			{
				"doctype": "POS Closing Entry",
				"period_start_date": "2026-10-20 08:00:00",
				"period_end_date": "2026-10-20 18:00:00",
				"posting_date": "2026-10-20",
				"posting_time": "17:30:00",
				"company": COMPANY,
				"pos_profile": POS_PROFILE,
				"pos_opening_entry": opening.name,
				"user": "Administrator",
				"pos_transactions": [
					{
						"pos_invoice": sale.name,
						"posting_date": sale.posting_date,
						"customer": sale.customer,
						"grand_total": sale.grand_total,
						"is_return": 0,
					},
					{
						"pos_invoice": ret.name,
						"posting_date": ret.posting_date,
						"customer": ret.customer,
						"grand_total": ret.grand_total,
						"is_return": 1,
					},
				],
				"payment_reconciliation": [
					{
						"mode_of_payment": "Cash",
						"opening_amount": 0,
						"expected_amount": 200.0,
						"closing_amount": 200.0,
					}
				],
			}
		)
		closing.insert(ignore_permissions=True)
		closing.submit()
		self._closings.append(closing.name)
		frappe.db.commit()

		return opening, sale, ret, closing

	def _assert_fully_cancelled_shift(
		self,
		opening_name: str,
		sale_name: str,
		ret_name: str,
		closing_name: str,
		sale_si: str,
		ret_cn: str,
		ml_sale: str,
		ml_ret: str,
	) -> None:
		# Linked Sales Invoice and Credit Note cancelled
		self.assertEqual(frappe.db.get_value("Sales Invoice", sale_si, "docstatus"), 2)
		self.assertEqual(frappe.db.get_value("Sales Invoice", sale_si, "status"), "Cancelled")
		self.assertEqual(frappe.db.get_value("Sales Invoice", ret_cn, "docstatus"), 2)
		self.assertEqual(frappe.db.get_value("Sales Invoice", ret_cn, "status"), "Cancelled")

		# Every related Merge Log cancelled
		self.assertEqual(frappe.db.get_value("POS Invoice Merge Log", ml_sale, "docstatus"), 2)
		self.assertEqual(frappe.db.get_value("POS Invoice Merge Log", ml_ret, "docstatus"), 2)

		# POS Closing Entry status is Cancelled
		pce_db = frappe.db.get_value(
			"POS Closing Entry", closing_name, ["docstatus", "status", "error_message"], as_dict=True
		)
		self.assertEqual(int(pce_db.docstatus), 2)
		self.assertEqual(pce_db.status, "Cancelled")
		self.assertFalse(pce_db.error_message)

		# POS Opening Entry reopened cleanly
		poe_db = frappe.db.get_value(
			"POS Opening Entry", opening_name, ["status", "pos_closing_entry"], as_dict=True
		)
		self.assertEqual(poe_db.status, "Open")
		self.assertFalse(poe_db.pos_closing_entry)

		# POS Invoices delinked from consolidated invoices
		self.assertFalse(frappe.db.get_value("POS Invoice", sale_name, "consolidated_invoice"))
		self.assertFalse(frappe.db.get_value("POS Invoice", ret_name, "consolidated_invoice"))
		self.assertNotEqual(frappe.db.get_value("POS Invoice", sale_name, "status"), "Consolidated")
		self.assertNotEqual(frappe.db.get_value("POS Invoice", ret_name, "status"), "Consolidated")

		# GL, SLE, PLE cancelled cleanly and Bin stock restored to 10.0
		for vno in (sale_si, ret_cn):
			self.assertEqual(
				frappe.db.count("GL Entry", {"voucher_type": "Sales Invoice", "voucher_no": vno, "is_cancelled": 0}),
				0,
			)
			self.assertEqual(
				frappe.db.count(
					"Stock Ledger Entry", {"voucher_type": "Sales Invoice", "voucher_no": vno, "is_cancelled": 0}
				),
				0,
			)
			self.assertEqual(
				frappe.db.count(
					"Payment Ledger Entry", {"voucher_type": "Sales Invoice", "voucher_no": vno, "delinked": 0}
				),
				0,
			)
		self.assertEqual(
			flt(frappe.db.get_value("Bin", {"item_code": self._item_code, "warehouse": WAREHOUSE}, "actual_qty")),
			10.0,
		)

	def _assert_fully_submitted_shift(
		self,
		opening_name: str,
		sale_name: str,
		ret_name: str,
		closing_name: str,
		sale_si: str,
		ret_cn: str,
		ml_sale: str,
		ml_ret: str,
	) -> None:
		# POS Closing Entry MUST remain cleanly docstatus=1, status='Submitted' (never 'Cancelled')
		pce_db = frappe.db.get_value(
			"POS Closing Entry", closing_name, ["docstatus", "status", "error_message"], as_dict=True
		)
		self.assertEqual(int(pce_db.docstatus), 1)
		self.assertEqual(pce_db.status, "Submitted")
		self.assertFalse(pce_db.error_message)

		# Opening Entry remains Closed and linked to closing_name
		poe_db = frappe.db.get_value(
			"POS Opening Entry", opening_name, ["status", "pos_closing_entry"], as_dict=True
		)
		self.assertEqual(poe_db.status, "Closed")
		self.assertEqual(poe_db.pos_closing_entry, closing_name)

		# Both Merge Logs, Sales Invoice, Credit Note, and POS Invoice links remain intact
		self.assertEqual(frappe.db.get_value("POS Invoice Merge Log", ml_ret, "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("POS Invoice Merge Log", ml_sale, "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("Sales Invoice", ret_cn, "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("Sales Invoice", sale_si, "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("POS Invoice", ret_name, "consolidated_invoice"), ret_cn)
		self.assertEqual(frappe.db.get_value("POS Invoice", sale_name, "consolidated_invoice"), sale_si)
		self.assertEqual(frappe.db.get_value("POS Invoice", ret_name, "status"), "Consolidated")
		self.assertEqual(frappe.db.get_value("POS Invoice", sale_name, "status"), "Consolidated")

		# GL, SLE, PLE remain active and Bin remains 8.0
		for vno in (sale_si, ret_cn):
			self.assertGreater(
				frappe.db.count("GL Entry", {"voucher_type": "Sales Invoice", "voucher_no": vno, "is_cancelled": 0}),
				0,
			)
			self.assertGreater(
				frappe.db.count(
					"Stock Ledger Entry", {"voucher_type": "Sales Invoice", "voucher_no": vno, "is_cancelled": 0}
				),
				0,
			)
			self.assertGreater(
				frappe.db.count(
					"Payment Ledger Entry", {"voucher_type": "Sales Invoice", "voucher_no": vno, "delinked": 0}
				),
				0,
			)
		self.assertEqual(
			flt(frappe.db.get_value("Bin", {"item_code": self._item_code, "warehouse": WAREHOUSE}, "actual_qty")),
			8.0,
		)

	# ------------------------------------------------------------------
	# 1. Normal cancellation: full ERPNext lifecycle hooks, ledgers, zero inner commit/rollback
	# ------------------------------------------------------------------
	def test_1_normal_cancel_sale_and_return_full_lifecycle(self) -> None:
		opening, sale, ret, closing = self._create_shift_with_sale_and_return(skip_auto_consolidate=True)

		sale_si = frappe.db.get_value("POS Invoice", sale.name, "consolidated_invoice")
		ret_cn = frappe.db.get_value("POS Invoice", ret.name, "consolidated_invoice")
		self.assertTrue(sale_si)
		self.assertTrue(ret_cn)
		self.assertEqual(frappe.db.get_value("Sales Invoice", ret_cn, "return_against"), sale_si)
		self.assertEqual(
			flt(frappe.db.get_value("Bin", {"item_code": self._item_code, "warehouse": WAREHOUSE}, "actual_qty")),
			8.0,
		)

		ml_sale = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_invoice": sale_si}, "name")
		ml_ret = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_credit_note": ret_cn}, "name")
		self.assertNotEqual(ml_sale, ml_ret)

		cancelled_ml_order: list[str] = []
		cancelled_si_order: list[str] = []
		backlink_checked: list[tuple[str, str]] = []

		orig_ml_cancel = POSInvoiceMergeLog.on_cancel
		orig_si_cancel = SalesInvoice.on_cancel
		orig_backlink = Document.check_no_back_links_exist

		def _track_ml_cancel(ml_self):
			cancelled_ml_order.append(ml_self.name)
			return orig_ml_cancel(ml_self)

		def _track_si_cancel(si_self):
			cancelled_si_order.append(si_self.name)
			return orig_si_cancel(si_self)

		def _track_backlink(doc_self):
			backlink_checked.append((doc_self.doctype, doc_self.name))
			return orig_backlink(doc_self)

		closing_doc = frappe.get_doc("POS Closing Entry", closing.name)
		with (
			patch.object(POSInvoiceMergeLog, "on_cancel", _track_ml_cancel),
			patch.object(SalesInvoice, "on_cancel", _track_si_cancel),
			patch.object(Document, "check_no_back_links_exist", _track_backlink),
			patch.object(frappe.db, "commit", wraps=frappe.db.commit) as commit_spy,
			patch.object(frappe.db, "rollback", wraps=frappe.db.rollback) as rollback_spy,
		):
			closing_doc.cancel()
			# Outer transaction owns commit/rollback: zero inner calls allowed
			self.assertEqual(commit_spy.call_count, 0)
			self.assertEqual(rollback_spy.call_count, 0)

		frappe.db.commit()

		# Credit Note merge log and Credit Note Sales Invoice cancelled strictly before Sale
		self.assertEqual(cancelled_ml_order, [ml_ret, ml_sale])
		self.assertEqual(cancelled_si_order, [ret_cn, sale_si])
		# Standard Frappe back-link check ran for POS Closing Entry, Merge Logs, and Sales Invoices
		self.assertIn(("POS Closing Entry", closing.name), backlink_checked)
		self.assertIn(("POS Invoice Merge Log", ml_ret), backlink_checked)
		self.assertIn(("POS Invoice Merge Log", ml_sale), backlink_checked)

		self._assert_fully_cancelled_shift(
			opening.name, sale.name, ret.name, closing.name, sale_si, ret_cn, ml_sale, ml_ret
		)

	# ------------------------------------------------------------------
	# 2. Deterministic Credit-Note-first order under IDENTICAL and REVERSED creation timestamps
	# ------------------------------------------------------------------
	def test_2_deterministic_credit_note_first_with_identical_and_reversed_creation(self) -> None:
		# Sub-case A: Identical creation timestamp down to the microsecond
		opening_a, sale_a, ret_a, closing_a = self._create_shift_with_sale_and_return(
			skip_auto_consolidate=True
		)
		sale_si_a = frappe.db.get_value("POS Invoice", sale_a.name, "consolidated_invoice")
		ret_cn_a = frappe.db.get_value("POS Invoice", ret_a.name, "consolidated_invoice")
		ml_sale_a = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_invoice": sale_si_a}, "name")
		ml_ret_a = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_credit_note": ret_cn_a}, "name")

		shared_ts = get_datetime(frappe.db.get_value("POS Invoice Merge Log", ml_ret_a, "creation"))
		frappe.db.sql(
			"UPDATE `tabPOS Invoice Merge Log` SET `creation` = %s WHERE `name` IN (%s, %s)",
			(shared_ts, ml_sale_a, ml_ret_a),
		)
		frappe.db.commit()

		self.assertEqual(
			get_submitted_merge_logs_for_closing_entry(closing_a.name),
			[ml_ret_a, ml_sale_a],
		)

		seen_a: list[str] = []
		orig_ml_cancel = POSInvoiceMergeLog.on_cancel

		def _track_a(ml_self):
			seen_a.append(ml_self.name)
			return orig_ml_cancel(ml_self)

		with patch.object(POSInvoiceMergeLog, "on_cancel", _track_a):
			frappe.get_doc("POS Closing Entry", closing_a.name).cancel()
		frappe.db.commit()

		self.assertEqual(seen_a, [ml_ret_a, ml_sale_a])
		self._assert_fully_cancelled_shift(
			opening_a.name, sale_a.name, ret_a.name, closing_a.name, sale_si_a, ret_cn_a, ml_sale_a, ml_ret_a
		)

		# Sub-case B: Reversed creation timestamp (ml_sale.creation > ml_ret.creation)
		# Standard ERPNext frappe.get_all() returns [ml_sale, ml_ret], which used to throw LinkExistsError.
		opening_b, sale_b, ret_b, closing_b = self._create_shift_with_sale_and_return(
			skip_auto_consolidate=True
		)
		sale_si_b = frappe.db.get_value("POS Invoice", sale_b.name, "consolidated_invoice")
		ret_cn_b = frappe.db.get_value("POS Invoice", ret_b.name, "consolidated_invoice")
		ml_sale_b = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_invoice": sale_si_b}, "name")
		ml_ret_b = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_credit_note": ret_cn_b}, "name")

		ml_ret_creation = get_datetime(frappe.db.get_value("POS Invoice Merge Log", ml_ret_b, "creation"))
		frappe.db.sql(
			"UPDATE `tabPOS Invoice Merge Log` SET `creation` = %s WHERE `name` = %s",
			(ml_ret_creation + timedelta(seconds=10), ml_sale_b),
		)
		frappe.db.commit()

		# Confirm ERPNext's default query WOULD sort sale before return
		self.assertEqual(
			frappe.get_all("POS Invoice Merge Log", filters={"pos_closing_entry": closing_b.name}, pluck="name"),
			[ml_sale_b, ml_ret_b],
		)
		# Confirm our deterministic query STILL puts Credit Note strictly first
		self.assertEqual(
			get_submitted_merge_logs_for_closing_entry(closing_b.name),
			[ml_ret_b, ml_sale_b],
		)

		seen_b: list[str] = []

		def _track_b(ml_self):
			seen_b.append(ml_self.name)
			return orig_ml_cancel(ml_self)

		with patch.object(POSInvoiceMergeLog, "on_cancel", _track_b):
			frappe.get_doc("POS Closing Entry", closing_b.name).cancel()
		frappe.db.commit()

		self.assertEqual(seen_b, [ml_ret_b, ml_sale_b])
		self._assert_fully_cancelled_shift(
			opening_b.name, sale_b.name, ret_b.name, closing_b.name, sale_si_b, ret_cn_b, ml_sale_b, ml_ret_b
		)

	# ------------------------------------------------------------------
	# 3. Only submitted merge logs (docstatus = 1) are queried and cancelled
	# ------------------------------------------------------------------
	def test_3_queries_only_submitted_merge_logs_and_skips_already_cancelled(self) -> None:
		opening, sale, ret, closing = self._create_shift_with_sale_and_return(skip_auto_consolidate=True)

		sale_si = frappe.db.get_value("POS Invoice", sale.name, "consolidated_invoice")
		ret_cn = frappe.db.get_value("POS Invoice", ret.name, "consolidated_invoice")
		ml_sale = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_invoice": sale_si}, "name")
		ml_ret = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_credit_note": ret_cn}, "name")

		# Pre-cancel ml_ret so only ml_sale remains submitted (docstatus = 1)
		ret_ml_doc = frappe.get_doc("POS Invoice Merge Log", ml_ret)
		ret_ml_doc.flags.ignore_permissions = True
		ret_ml_doc.cancel()
		frappe.db.commit()

		self.assertEqual(get_submitted_merge_logs_for_closing_entry(closing.name), [ml_sale])

		seen: list[str] = []
		orig_ml_cancel = POSInvoiceMergeLog.on_cancel

		def _track(ml_self):
			seen.append(ml_self.name)
			return orig_ml_cancel(ml_self)

		with patch.object(POSInvoiceMergeLog, "on_cancel", _track):
			frappe.get_doc("POS Closing Entry", closing.name).cancel()
		frappe.db.commit()

		# Only the still-submitted merge log was cancelled
		self.assertEqual(seen, [ml_sale])
		self._assert_fully_cancelled_shift(
			opening.name, sale.name, ret.name, closing.name, sale_si, ret_cn, ml_sale, ml_ret
		)

	# ------------------------------------------------------------------
	# 4. Injected mid-cancellation failure -> outer rollback -> clean Submitted state -> retry succeeds
	# ------------------------------------------------------------------
	def test_4_mid_cancellation_failure_outer_rollback_and_retry_recovery(self) -> None:
		opening, sale, ret, closing = self._create_shift_with_sale_and_return(skip_auto_consolidate=True)

		sale_si = frappe.db.get_value("POS Invoice", sale.name, "consolidated_invoice")
		ret_cn = frappe.db.get_value("POS Invoice", ret.name, "consolidated_invoice")
		ml_sale = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_invoice": sale_si}, "name")
		ml_ret = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_credit_note": ret_cn}, "name")

		orig_on_cancel = POSInvoiceMergeLog.on_cancel
		seen: list[str] = []

		def _fail_on_second(ml_self):
			seen.append(ml_self.name)
			if ml_self.name == ml_sale:
				raise RuntimeError("Simulated mid-cancellation failure on second merge log")
			return orig_on_cancel(ml_self)

		closing_doc = frappe.get_doc("POS Closing Entry", closing.name)
		with (
			patch.object(POSInvoiceMergeLog, "on_cancel", _fail_on_second),
			patch.object(frappe.db, "commit", wraps=frappe.db.commit) as commit_spy,
			patch.object(frappe.db, "rollback", wraps=frappe.db.rollback) as rollback_spy,
		):
			with self.assertRaisesRegex(RuntimeError, "Simulated mid-cancellation failure"):
				closing_doc.cancel()
			# Neither commit nor rollback was called prematurely inside on_cancel()
			self.assertEqual(commit_spy.call_count, 0)
			self.assertEqual(rollback_spy.call_count, 0)

		# Confirm ml_ret actually ran on_cancel BEFORE failure on ml_sale
		self.assertEqual(seen, [ml_ret, ml_sale])

		# Outer Frappe transaction rolls back (equivalent to frappe/app.py finally: rollback())
		frappe.db.rollback()

		# Everything rolled back atomically:
		# - POS Closing Entry stays docstatus=1, status='Submitted' (NEVER 'Cancelled'!)
		# - Opening Entry stays Closed
		# - Both merge logs, Sales Invoice, Credit Note, POS Invoices, GL/SLE/PLE, Bin=8.0 intact
		self._assert_fully_submitted_shift(
			opening.name, sale.name, ret.name, closing.name, sale_si, ret_cn, ml_sale, ml_ret
		)

		# Now retry cancellation cleanly after transient failure clears -> must succeed completely!
		retry_seen: list[str] = []

		def _track_retry(ml_self):
			retry_seen.append(ml_self.name)
			return orig_on_cancel(ml_self)

		with patch.object(POSInvoiceMergeLog, "on_cancel", _track_retry):
			frappe.get_doc("POS Closing Entry", closing.name).cancel()
		frappe.db.commit()

		self.assertEqual(retry_seen, [ml_ret, ml_sale])
		self._assert_fully_cancelled_shift(
			opening.name, sale.name, ret.name, closing.name, sale_si, ret_cn, ml_sale, ml_ret
		)

	# ------------------------------------------------------------------
	# 5. Repeated cancellation on already-cancelled closing entry does not corrupt state
	# ------------------------------------------------------------------
	def test_5_repeated_cancellation_rejected_without_inconsistent_state(self) -> None:
		opening, sale, ret, closing = self._create_shift_with_sale_and_return(skip_auto_consolidate=True)

		sale_si = frappe.db.get_value("POS Invoice", sale.name, "consolidated_invoice")
		ret_cn = frappe.db.get_value("POS Invoice", ret.name, "consolidated_invoice")
		ml_sale = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_invoice": sale_si}, "name")
		ml_ret = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_credit_note": ret_cn}, "name")

		frappe.get_doc("POS Closing Entry", closing.name).cancel()
		frappe.db.commit()

		# Attempting to cancel an already-cancelled POS Closing Entry must fail cleanly
		with (
			patch.object(frappe.db, "commit", wraps=frappe.db.commit) as commit_spy,
			patch.object(frappe.db, "rollback", wraps=frappe.db.rollback) as rollback_spy,
		):
			with self.assertRaisesRegex(frappe.ValidationError, "Cannot edit cancelled document"):
				frappe.get_doc("POS Closing Entry", closing.name).cancel()
			self.assertEqual(commit_spy.call_count, 0)
			self.assertEqual(rollback_spy.call_count, 0)

		frappe.db.rollback()

		# Direct helper call on already-cancelled closing entry is an idempotent no-op
		from jahan_kodak.api.pos_consolidation import cancel_closing_entry_merge_logs_in_tx

		self.assertEqual(cancel_closing_entry_merge_logs_in_tx(closing.name), [])

		# State remains cleanly cancelled with zero corruption
		self._assert_fully_cancelled_shift(
			opening.name, sale.name, ret.name, closing.name, sale_si, ret_cn, ml_sale, ml_ret
		)

	# ------------------------------------------------------------------
	# 6. Normal real-time consolidated shift cancellation leaves consolidated invoices untouched
	# ------------------------------------------------------------------
	def test_6_realtime_consolidated_invoices_remain_untouched(self) -> None:
		opening, sale, ret, closing = self._create_shift_with_sale_and_return(skip_auto_consolidate=False)

		sale_si = frappe.db.get_value("POS Invoice", sale.name, "consolidated_invoice")
		ret_cn = frappe.db.get_value("POS Invoice", ret.name, "consolidated_invoice")
		ml_sale = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_invoice": sale_si}, "name")
		ml_ret = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_credit_note": ret_cn}, "name")

		# Real-time merge logs have pos_closing_entry = NULL
		self.assertFalse(frappe.db.get_value("POS Invoice Merge Log", ml_sale, "pos_closing_entry"))
		self.assertFalse(frappe.db.get_value("POS Invoice Merge Log", ml_ret, "pos_closing_entry"))
		self.assertEqual(get_submitted_merge_logs_for_closing_entry(closing.name), [])

		with (
			patch.object(frappe.db, "commit", wraps=frappe.db.commit) as commit_spy,
			patch.object(frappe.db, "rollback", wraps=frappe.db.rollback) as rollback_spy,
		):
			frappe.get_doc("POS Closing Entry", closing.name).cancel()
			self.assertEqual(commit_spy.call_count, 0)
			self.assertEqual(rollback_spy.call_count, 0)
		frappe.db.commit()

		# Closing Entry cancelled & Opening Entry reopened
		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "docstatus"), 2)
		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "status"), "Cancelled")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening.name, "status"), "Open")
		self.assertFalse(frappe.db.get_value("POS Opening Entry", opening.name, "pos_closing_entry"))

		# Real-time Merge Logs, Sales Invoice, Credit Note, GL, SLE, PLE, and Bin remain 100% untouched
		self.assertEqual(frappe.db.get_value("POS Invoice Merge Log", ml_sale, "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("POS Invoice Merge Log", ml_ret, "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("Sales Invoice", sale_si, "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("Sales Invoice", ret_cn, "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("POS Invoice", sale.name, "consolidated_invoice"), sale_si)
		self.assertEqual(frappe.db.get_value("POS Invoice", ret.name, "consolidated_invoice"), ret_cn)
		for vno in (sale_si, ret_cn):
			self.assertGreater(
				frappe.db.count("GL Entry", {"voucher_type": "Sales Invoice", "voucher_no": vno, "is_cancelled": 0}),
				0,
			)
			self.assertGreater(
				frappe.db.count(
					"Stock Ledger Entry", {"voucher_type": "Sales Invoice", "voucher_no": vno, "is_cancelled": 0}
				),
				0,
			)
			self.assertGreater(
				frappe.db.count(
					"Payment Ledger Entry", {"voucher_type": "Sales Invoice", "voucher_no": vno, "delinked": 0}
				),
				0,
			)
		self.assertEqual(
			flt(frappe.db.get_value("Bin", {"item_code": self._item_code, "warehouse": WAREHOUSE}, "actual_qty")),
			8.0,
		)

	# ------------------------------------------------------------------
	# 7. strict_sync_transaction(forbid_inner_commit=True) + Desk cancel RPC + never calls cancel_merge_logs
	# ------------------------------------------------------------------
	def test_7_strict_tx_compatibility_desk_cancel_rpc_and_no_erpnext_cancel_merge_logs(self) -> None:
		opening, sale, ret, closing = self._create_shift_with_sale_and_return(skip_auto_consolidate=True)

		sale_si = frappe.db.get_value("POS Invoice", sale.name, "consolidated_invoice")
		ret_cn = frappe.db.get_value("POS Invoice", ret.name, "consolidated_invoice")
		ml_sale = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_invoice": sale_si}, "name")
		ml_ret = frappe.db.get_value("POS Invoice Merge Log", {"consolidated_credit_note": ret_cn}, "name")

		orig_on_cancel = POSInvoiceMergeLog.on_cancel

		def _fail_on_sale(ml_self):
			if ml_self.name == ml_sale:
				raise RuntimeError("Boom inside strict_sync_transaction")
			return orig_on_cancel(ml_self)

		# Part A: Failure inside strict_sync_transaction(forbid_inner_commit=True) automatically rolls back
		# and NEVER calls ERPNext's cancel_merge_logs()
		with (
			patch.object(
				ml_module,
				"cancel_merge_logs",
				side_effect=AssertionError("ERPNext cancel_merge_logs() must not be called"),
			),
			patch.object(POSInvoiceMergeLog, "on_cancel", _fail_on_sale),
		):
			with self.assertRaisesRegex(RuntimeError, "Boom inside strict_sync_transaction"):
				with strict_sync_transaction(forbid_inner_commit=True):
					desk_cancel(doctype="POS Closing Entry", name=closing.name)

		self._assert_fully_submitted_shift(
			opening.name, sale.name, ret.name, closing.name, sale_si, ret_cn, ml_sale, ml_ret
		)

		# Part B: Success through Desk cancel RPC inside strict_sync_transaction(forbid_inner_commit=True)
		with patch.object(
			ml_module,
			"cancel_merge_logs",
			side_effect=AssertionError("ERPNext cancel_merge_logs() must not be called"),
		):
			with strict_sync_transaction(forbid_inner_commit=True):
				desk_cancel(doctype="POS Closing Entry", name=closing.name)

		self._assert_fully_cancelled_shift(
			opening.name, sale.name, ret.name, closing.name, sale_si, ret_cn, ml_sale, ml_ret
		)
