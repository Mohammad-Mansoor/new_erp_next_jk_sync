"""Phase 1C tests: Shared no-commit POS Invoice consolidation helper, B1/B2, owner, and caller wiring."""

from __future__ import annotations

import uuid
from datetime import date, time

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt, get_time, getdate

from erpnext.accounts.doctype.pos_invoice.pos_invoice import make_sales_return
from erpnext.accounts.doctype.pos_invoice_merge_log.pos_invoice_merge_log import (
	POSInvoiceMergeLog,
)

from jahan_kodak.api.pos_consolidation import (
	_SyncPOSInvoiceMergeLog,
	consolidate_single_pos_invoice_in_tx,
)
from jk_sync.db.tx import (
	FencingLostError,
	SyncTransactionCommitError,
	execute_fenced_update,
	strict_sync_transaction,
)
from jk_sync.sync.consolidation import (
	consolidate_single_pos_invoice_in_tx as jk_sync_consolidate_in_tx,
)


POS_PROFILE = "Kabul Cash Register"
COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
ITEM_CODE = "_Test Exch Item A"
WAREHOUSE = "Kabul Center - JK"
RESTRICTED_CASHIER_EMAIL = "phase1c_cashier_test@example.com"


class TestPhase1CConsolidation(FrappeTestCase):
	"""All tests roll back cleanly on tearDown so development.localhost data remains untouched."""

	def setUp(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		# Start a clean transaction boundary before each test
		frappe.db.rollback()

	def tearDown(self) -> None:
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.set_user("Administrator")
		if getattr(frappe.db, "_conn", None) and getattr(frappe.db._conn, "open", False):
			frappe.db.rollback()

	def _create_pos_invoice(
		self,
		*,
		qty: float = 2,
		rate: float = 150.0,
		posting_date: str = "2026-10-15",
		posting_time: str = "11:22:33",
		skip_auto_consolidate: bool = True,
		owner: str | None = None,
	):
		prev_skip = getattr(frappe.flags, "skip_pos_auto_consolidation", False)
		prev_syncing = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.skip_pos_auto_consolidation = skip_auto_consolidate
		frappe.flags.is_syncing = True  # Avoid enqueuing test rows into local Outbox
		try:
			inv = frappe.new_doc("POS Invoice")
			inv.company = COMPANY
			inv.customer = CUSTOMER
			inv.pos_profile = POS_PROFILE
			inv.is_pos = 1
			inv.set_posting_time = 1
			inv.posting_date = posting_date
			inv.posting_time = posting_time
			inv.append(
				"items",
				{
					"item_code": ITEM_CODE,
					"qty": qty,
					"rate": rate,
					"warehouse": WAREHOUSE,
				},
			)
			inv.set_missing_values()
			inv.calculate_taxes_and_totals()
			inv.set("payments", [])
			inv.append("payments", {"mode_of_payment": "Cash", "amount": inv.grand_total})
			inv.insert(ignore_permissions=True)
			inv.submit()

			if owner and owner != inv.owner:
				frappe.db.sql(
					"UPDATE `tabPOS Invoice` SET `owner` = %s WHERE `name` = %s",
					(owner, inv.name),
				)
				inv.owner = owner
				frappe.clear_document_cache("POS Invoice", inv.name)
			return inv
		finally:
			frappe.flags.skip_pos_auto_consolidation = prev_skip
			frappe.flags.is_syncing = prev_syncing

	def _create_pos_return(
		self,
		orig_pos_invoice_name: str,
		*,
		return_qty: float = 1,
		posting_date: str = "2026-10-15",
		posting_time: str = "12:34:56",
		skip_auto_consolidate: bool = True,
		owner: str | None = None,
	):
		prev_skip = getattr(frappe.flags, "skip_pos_auto_consolidation", False)
		prev_syncing = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.skip_pos_auto_consolidation = skip_auto_consolidate
		frappe.flags.is_syncing = True
		try:
			ret = make_sales_return(orig_pos_invoice_name)
			ret.set_posting_time = 1
			ret.posting_date = posting_date
			ret.posting_time = posting_time
			ret.items[0].qty = -1 * abs(return_qty)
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

			if owner and owner != ret.owner:
				frappe.db.sql(
					"UPDATE `tabPOS Invoice` SET `owner` = %s WHERE `name` = %s",
					(owner, ret.name),
				)
				ret.owner = owner
				frappe.clear_document_cache("POS Invoice", ret.name)
			return ret
		finally:
			frappe.flags.skip_pos_auto_consolidation = prev_skip
			frappe.flags.is_syncing = prev_syncing

	def _create_restricted_pos_cashier(self) -> str:
		"""Create an in-transaction restricted User with Sales User role ONLY (cannot submit Merge Log)."""
		if not frappe.db.exists("User", RESTRICTED_CASHIER_EMAIL):
			u = frappe.get_doc(
				{
					"doctype": "User",
					"email": RESTRICTED_CASHIER_EMAIL,
					"first_name": "Phase1C",
					"last_name": "Cashier",
					"enabled": 1,
					"send_welcome_email": 0,
					"roles": [{"role": "Sales User"}],
				}
			)
			u.insert(ignore_permissions=True)
		return RESTRICTED_CASHIER_EMAIL

	def _snapshot_accounting_and_stock(self, sales_invoice_name: str) -> dict:
		si = frappe.get_doc("Sales Invoice", sales_invoice_name)
		gle = frappe.db.sql(
			"""
			SELECT account, ROUND(debit, 4) AS debit, ROUND(credit, 4) AS credit,
			       COALESCE(party_type, '') AS party_type, COALESCE(party, '') AS party,
			       company, posting_date
			FROM `tabGL Entry`
			WHERE voucher_type = 'Sales Invoice' AND voucher_no = %s AND is_cancelled = 0
			ORDER BY account, debit, credit, party_type, party
			""",
			(sales_invoice_name,),
			as_dict=True,
		)
		sle = frappe.db.sql(
			"""
			SELECT item_code, warehouse, ROUND(actual_qty, 4) AS actual_qty,
			       company, posting_date, posting_time
			FROM `tabStock Ledger Entry`
			WHERE voucher_type = 'Sales Invoice' AND voucher_no = %s AND is_cancelled = 0
			ORDER BY item_code, warehouse, actual_qty
			""",
			(sales_invoice_name,),
			as_dict=True,
		)
		ple = frappe.db.sql(
			"""
			SELECT account, ROUND(amount, 4) AS amount, COALESCE(party, '') AS party,
			       company, posting_date
			FROM `tabPayment Ledger Entry`
			WHERE voucher_type = 'Sales Invoice' AND voucher_no = %s AND delinked = 0
			ORDER BY account, amount, party
			""",
			(sales_invoice_name,),
			as_dict=True,
		)
		return {
			"company": si.company,
			"customer": si.customer,
			"posting_date": getdate(si.posting_date),
			"posting_time": get_time(si.posting_time),
			"is_pos": int(si.is_pos),
			"is_consolidated": int(si.is_consolidated),
			"update_stock": int(si.update_stock),
			"is_return": int(si.is_return),
			"grand_total": round(flt(si.grand_total), 4),
			"net_total": round(flt(si.net_total), 4),
			"paid_amount": round(flt(si.paid_amount), 4),
			"items": [
				(i.item_code, i.warehouse, round(flt(i.qty), 4), round(flt(i.net_amount), 4))
				for i in si.items
			],
			"payments": [
				(p.mode_of_payment, p.account, round(flt(p.amount), 4))
				for p in si.payments
			],
			"gle": [tuple(row.values()) for row in gle],
			"sle": [tuple(row.values()) for row in sle],
			"ple": [tuple(row.values()) for row in ple],
		}

	# ------------------------------------------------------------------
	# Test 1: Re-export identity + auto_consolidate_pos_invoice() path
	# ------------------------------------------------------------------
	def test_auto_consolidate_pos_invoice_sale_and_return_path(self) -> None:
		self.assertIs(jk_sync_consolidate_in_tx, consolidate_single_pos_invoice_in_tx)

		# Confirm Global Defaults.default_company differs from POS Invoice company (B2 guard)
		default_company = frappe.db.get_single_value("Global Defaults", "default_company")
		self.assertNotEqual(default_company, COMPANY)

		# Path 1: Normal Sale submitted WITH auto_consolidate_pos_invoice active
		sale_inv = self._create_pos_invoice(
			qty=3,
			rate=200.0,
			posting_date="2026-10-16",
			posting_time="09:15:45",
			skip_auto_consolidate=False,
		)
		# In-memory doc.consolidated_invoice must NOT be mutated during on_submit (legacy sync safety)
		self.assertFalse(sale_inv.consolidated_invoice)

		sale_db = frappe.db.get_value(
			"POS Invoice", sale_inv.name, ["status", "consolidated_invoice"], as_dict=True
		)
		self.assertEqual(sale_db.status, "Consolidated")
		self.assertTrue(sale_db.consolidated_invoice)

		sale_ml_name = frappe.db.get_value(
			"POS Invoice Reference",
			{"pos_invoice": sale_inv.name, "parenttype": "POS Invoice Merge Log"},
			"parent",
		)
		sale_ml = frappe.get_doc("POS Invoice Merge Log", sale_ml_name)
		self.assertEqual(sale_ml.docstatus, 1)
		self.assertEqual(sale_ml.company, COMPANY)  # B2 fixed!
		self.assertEqual(sale_ml.consolidated_invoice, sale_db.consolidated_invoice)

		sale_si = frappe.get_doc("Sales Invoice", sale_db.consolidated_invoice)
		self.assertEqual(sale_si.company, COMPANY)
		self.assertEqual(getdate(sale_si.posting_date), date(2026, 10, 16))
		self.assertEqual(get_time(sale_si.posting_time), time(9, 15, 45))
		self.assertEqual(int(sale_si.update_stock), 1)
		self.assertEqual(int(sale_si.is_consolidated), 1)

		# Path 1b: Return submitted WITH auto_consolidate_pos_invoice active
		ret_inv = self._create_pos_return(
			sale_inv.name,
			return_qty=1,
			posting_date="2026-10-16",
			posting_time="10:00:00",
			skip_auto_consolidate=False,
		)
		ret_db = frappe.db.get_value(
			"POS Invoice", ret_inv.name, ["status", "consolidated_invoice"], as_dict=True
		)
		self.assertEqual(ret_db.status, "Consolidated")
		self.assertTrue(ret_db.consolidated_invoice)

		ret_si = frappe.get_doc("Sales Invoice", ret_db.consolidated_invoice)
		self.assertEqual(int(ret_si.is_return), 1)
		self.assertEqual(ret_si.return_against, sale_si.name)
		self.assertEqual(ret_si.company, COMPANY)
		self.assertEqual(round(flt(ret_si.grand_total), 4), -200.0)

	# ------------------------------------------------------------------
	# Test 2: CustomPOSClosingEntry < 10 unconsolidated fallback path
	# ------------------------------------------------------------------
	def test_custom_pos_closing_entry_under_10_path_consolidates_without_commit(self) -> None:
		# Create a POS Opening Entry for this test shift
		opening = frappe.get_doc(
			{
				"doctype": "POS Opening Entry",
				"period_start_date": "2026-10-17 08:00:00",
				"posting_date": "2026-10-17",
				"company": COMPANY,
				"pos_profile": POS_PROFILE,
				"user": "Administrator",
				"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0}],
			}
		)
		frappe.flags.is_syncing = True
		opening.insert(ignore_permissions=True)
		opening.submit()

		# Create 2 unconsolidated POS Invoices: 1 sale + 1 return against it
		sale_inv = self._create_pos_invoice(
			qty=2,
			rate=150.0,
			posting_date="2026-10-17",
			posting_time="09:00:00",
			skip_auto_consolidate=True,
		)
		ret_inv = self._create_pos_return(
			sale_inv.name,
			return_qty=1,
			posting_date="2026-10-17",
			posting_time="09:30:00",
			skip_auto_consolidate=True,
		)
		self.assertFalse(frappe.db.get_value("POS Invoice", sale_inv.name, "consolidated_invoice"))
		self.assertFalse(frappe.db.get_value("POS Invoice", ret_inv.name, "consolidated_invoice"))

		# Intentionally list return BEFORE original sale in pos_transactions to prove ordering safety
		closing = frappe.get_doc(
			{
				"doctype": "POS Closing Entry",
				"period_start_date": "2026-10-17 08:00:00",
				"period_end_date": "2026-10-17 18:00:00",
				"posting_date": "2026-10-17",
				"posting_time": "17:45:12",
				"company": COMPANY,
				"pos_profile": POS_PROFILE,
				"pos_opening_entry": opening.name,
				"user": "Administrator",
				"pos_transactions": [
					{
						"pos_invoice": ret_inv.name,
						"posting_date": ret_inv.posting_date,
						"customer": ret_inv.customer,
						"grand_total": ret_inv.grand_total,
						"is_return": 1,
					},
					{
						"pos_invoice": sale_inv.name,
						"posting_date": sale_inv.posting_date,
						"customer": sale_inv.customer,
						"grand_total": sale_inv.grand_total,
						"is_return": 0,
					},
				],
				"payment_reconciliation": [
					{"mode_of_payment": "Cash", "opening_amount": 0, "expected_amount": 150.0, "closing_amount": 150.0}
				],
			}
		)

		# Verify NO commit happens during CustomPOSClosingEntry.on_submit() (<10 path)
		orig_commit = frappe.db.commit
		commit_called = False

		def _detect_commit(*_a, **_kw):
			nonlocal commit_called
			commit_called = True
			raise AssertionError("Unexpected frappe.db.commit() inside CustomPOSClosingEntry.on_submit()")

		frappe.db.commit = _detect_commit
		try:
			frappe.flags.is_syncing = True
			closing.insert(ignore_permissions=True)
			closing.submit()
		finally:
			frappe.db.commit = orig_commit
			frappe.flags.is_syncing = False

		self.assertFalse(commit_called)
		self.assertEqual(frappe.db.get_value("POS Closing Entry", closing.name, "status"), "Submitted")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", opening.name, "status"), "Closed")

		sale_si_name = frappe.db.get_value("POS Invoice", sale_inv.name, "consolidated_invoice")
		ret_si_name = frappe.db.get_value("POS Invoice", ret_inv.name, "consolidated_invoice")
		self.assertTrue(sale_si_name)
		self.assertTrue(ret_si_name)

		# Verify 1:1 merge logs linked to closing_entry with exact closing posting_date/time and company
		merge_logs = frappe.get_all(
			"POS Invoice Merge Log",
			filters={"pos_closing_entry": closing.name, "docstatus": 1},
			fields=["name", "company", "posting_date", "posting_time", "consolidated_invoice", "consolidated_credit_note"],
		)
		self.assertEqual(len(merge_logs), 2)
		for ml in merge_logs:
			self.assertEqual(ml.company, COMPANY)
			self.assertEqual(getdate(ml.posting_date), date(2026, 10, 17))
			self.assertEqual(get_time(ml.posting_time), time(17, 45, 12))

		# Credit Note must reference the consolidated Sale Invoice and exact closing posting_date/time
		ret_si = frappe.get_doc("Sales Invoice", ret_si_name)
		self.assertEqual(ret_si.return_against, sale_si_name)
		self.assertEqual(getdate(ret_si.posting_date), date(2026, 10, 17))
		self.assertEqual(get_time(ret_si.posting_time), time(17, 45, 12))

	# ------------------------------------------------------------------
	# Test 3: Exact Accounting B1 posting_date / posting_time replay (Sale & Credit Note)
	# ------------------------------------------------------------------
	def test_accounting_b1_exact_posting_date_and_time_replay(self) -> None:
		sale_inv = self._create_pos_invoice(
			qty=2,
			rate=100.0,
			posting_date="2026-10-10",
			posting_time="08:05:06",
			skip_auto_consolidate=True,
		)
		res_sale = consolidate_single_pos_invoice_in_tx(
			sale_inv.name,
			posting_date="2026-10-10",
			posting_time="08:05:19",
		)
		self.assertFalse(res_sale.already_consolidated)

		ml_sale = frappe.get_doc("POS Invoice Merge Log", res_sale.merge_log)
		self.assertEqual(getdate(ml_sale.posting_date), date(2026, 10, 10))
		self.assertEqual(get_time(ml_sale.posting_time), time(8, 5, 19))

		# Normal Sale Invoice takes POS Invoice's posting_date & posting_time
		si_sale = frappe.get_doc("Sales Invoice", res_sale.consolidated_invoice)
		self.assertEqual(getdate(si_sale.posting_date), date(2026, 10, 10))
		self.assertEqual(get_time(si_sale.posting_time), time(8, 5, 6))

		# Return Credit Note takes explicit Merge Log posting_date & posting_time (even if replayed hours later)
		ret_inv = self._create_pos_return(
			sale_inv.name,
			return_qty=1,
			posting_date="2026-10-10",
			posting_time="08:10:00",
			skip_auto_consolidate=True,
		)
		res_ret = consolidate_single_pos_invoice_in_tx(
			ret_inv.name,
			posting_date="2026-10-10",
			posting_time="08:10:42",
		)
		self.assertFalse(res_ret.already_consolidated)

		si_ret = frappe.get_doc("Sales Invoice", res_ret.consolidated_invoice)
		self.assertEqual(getdate(si_ret.posting_date), date(2026, 10, 10))
		self.assertEqual(get_time(si_ret.posting_time), time(8, 10, 42))

		sle_ret = frappe.db.get_value(
			"Stock Ledger Entry",
			{"voucher_type": "Sales Invoice", "voucher_no": si_ret.name, "is_cancelled": 0},
			["posting_date", "posting_time", "actual_qty"],
			as_dict=True,
		)
		self.assertEqual(getdate(sle_ret.posting_date), date(2026, 10, 10))
		self.assertEqual(get_time(sle_ret.posting_time), time(8, 10, 42))
		self.assertEqual(round(flt(sle_ret.actual_qty), 4), 1.0)

	# ------------------------------------------------------------------
	# Test 4: Native cashier owner preserved (even restricted POS User) without wiping form_dict
	# ------------------------------------------------------------------
	def test_cashier_owner_preserved_and_http_session_state_intact(self) -> None:
		cashier = self._create_restricted_pos_cashier()
		sale_inv = self._create_pos_invoice(
			qty=1,
			rate=120.0,
			posting_date="2026-10-14",
			posting_time="14:00:00",
			skip_auto_consolidate=True,
			owner=cashier,
		)

		# Simulate active HTTP request state (Administrator worker or Desk session with form_dict)
		frappe.local.form_dict = frappe._dict({"cmd": "test_cmd", "keep_me": "yes"})
		orig_sid = getattr(frappe.local.session, "sid", None)

		res = consolidate_single_pos_invoice_in_tx(
			sale_inv.name,
			posting_date="2026-10-14",
			posting_time="14:00:05",
			preserve_owner=True,
		)

		# Caller session and HTTP form_dict must remain completely intact
		self.assertEqual(frappe.session.user, "Administrator")
		self.assertEqual(getattr(frappe.local.session, "sid", None), orig_sid)
		self.assertEqual(frappe.local.form_dict.get("keep_me"), "yes")

		# Merge Log, Sales Invoice, GL Entry, and SLE must all carry native cashier owner
		self.assertEqual(frappe.db.get_value("POS Invoice Merge Log", res.merge_log, "owner"), cashier)
		self.assertEqual(frappe.db.get_value("Sales Invoice", res.consolidated_invoice, "owner"), cashier)
		gle_owners = set(
			frappe.db.get_all(
				"GL Entry",
				filters={"voucher_type": "Sales Invoice", "voucher_no": res.consolidated_invoice},
				pluck="owner",
			)
		)
		sle_owners = set(
			frappe.db.get_all(
				"Stock Ledger Entry",
				filters={"voucher_type": "Sales Invoice", "voucher_no": res.consolidated_invoice},
				pluck="owner",
			)
		)
		self.assertEqual(gle_owners, {cashier})
		self.assertEqual(sle_owners, {cashier})

	# ------------------------------------------------------------------
	# Test 5: Before vs After equivalence — ERPNext POSInvoiceMergeLog vs shared helper
	# ------------------------------------------------------------------
	def test_before_after_accounting_stock_payment_equivalence(self) -> None:
		# Baseline: standard ERPNext POSInvoiceMergeLog (invoked directly without create_merge_logs commit)
		inv_legacy = self._create_pos_invoice(
			qty=2,
			rate=175.0,
			posting_date="2026-10-12",
			posting_time="13:15:00",
			skip_auto_consolidate=True,
		)
		legacy_ml = frappe.new_doc("POS Invoice Merge Log")
		legacy_ml.posting_date = getdate("2026-10-12")
		legacy_ml.posting_time = get_time("13:15:10")
		legacy_ml.company = None  # Reproduces legacy create_merge_logs(closing_entry=None) behavior
		legacy_ml.customer = inv_legacy.customer
		legacy_ml.set(
			"pos_invoices",
			[
				{
					"pos_invoice": inv_legacy.name,
					"posting_date": inv_legacy.posting_date,
					"grand_total": inv_legacy.grand_total,
					"customer": inv_legacy.customer,
					"is_return": 0,
				}
			],
		)
		legacy_ml.save(ignore_permissions=True)
		legacy_ml.submit()
		legacy_snap = self._snapshot_accounting_and_stock(legacy_ml.consolidated_invoice)

		# New shared helper on an identical POS Invoice
		inv_new = self._create_pos_invoice(
			qty=2,
			rate=175.0,
			posting_date="2026-10-12",
			posting_time="13:15:00",
			skip_auto_consolidate=True,
		)
		res_new = consolidate_single_pos_invoice_in_tx(
			inv_new.name,
			posting_date="2026-10-12",
			posting_time="13:15:10",
		)
		new_snap = self._snapshot_accounting_and_stock(res_new.consolidated_invoice)

		# Accounting, stock, payment, and Sales Invoice results must be 100% IDENTICAL
		self.assertEqual(new_snap, legacy_snap)

		# AND B2 bug is fixed on Merge Log: legacy got Test Company, new gets Jahan Kodak
		self.assertNotEqual(legacy_ml.company, COMPANY)
		self.assertEqual(frappe.db.get_value("POS Invoice Merge Log", res_new.merge_log, "company"), COMPANY)

	# ------------------------------------------------------------------
	# Test 6: Idempotency under duplicate consolidation calls
	# ------------------------------------------------------------------
	def test_duplicate_consolidation_is_idempotent(self) -> None:
		sale_inv = self._create_pos_invoice(
			qty=1,
			rate=90.0,
			posting_date="2026-10-13",
			posting_time="15:00:00",
			skip_auto_consolidate=True,
		)
		res1 = consolidate_single_pos_invoice_in_tx(
			sale_inv.name,
			posting_date="2026-10-13",
			posting_time="15:00:05",
		)
		res2 = consolidate_single_pos_invoice_in_tx(
			sale_inv.name,
			posting_date="2026-10-13",
			posting_time="15:05:00",
		)

		self.assertFalse(res1.already_consolidated)
		self.assertTrue(res2.already_consolidated)
		self.assertEqual(res2.consolidated_invoice, res1.consolidated_invoice)
		self.assertEqual(res2.merge_log, res1.merge_log)

		ml_count = frappe.db.count(
			"POS Invoice Reference",
			{"pos_invoice": sale_inv.name, "parenttype": "POS Invoice Merge Log"},
		)
		self.assertEqual(ml_count, 1)

	# ------------------------------------------------------------------
	# Test 7 & 8: Does NOT commit outer transaction; exception rolls back EVERYTHING
	# ------------------------------------------------------------------
	def test_no_internal_commit_and_exception_rolls_back_entire_transaction(self) -> None:
		probe_id = f"PHASE1C-PROBE-{uuid.uuid4().hex[:8]}"
		frappe.db.sql(
			"INSERT INTO `jk_sync_dep_recompute` (`event_id`, `created_at`) VALUES (%s, NOW(6))",
			(probe_id,),
		)

		sale_inv = self._create_pos_invoice(
			qty=2,
			rate=110.0,
			posting_date="2026-10-11",
			posting_time="16:00:00",
			skip_auto_consolidate=True,
		)
		res = consolidate_single_pos_invoice_in_tx(
			sale_inv.name,
			posting_date="2026-10-11",
			posting_time="16:00:10",
		)
		si_name = res.consolidated_invoice
		ml_name = res.merge_log
		pos_name = sale_inv.name

		# Simulate downstream failure and rollback entire outer transaction
		frappe.db.rollback()

		self.assertEqual(
			frappe.db.sql("SELECT 1 FROM `jk_sync_dep_recompute` WHERE `event_id` = %s", (probe_id,)),
			(),
			msg="Helper must not have committed outer probe row",
		)
		self.assertFalse(frappe.db.exists("POS Invoice", pos_name))
		self.assertFalse(frappe.db.exists("POS Invoice Merge Log", ml_name))
		self.assertFalse(frappe.db.exists("Sales Invoice", si_name))
		self.assertEqual(
			frappe.db.count("GL Entry", {"voucher_type": "Sales Invoice", "voucher_no": si_name}),
			0,
		)
		self.assertEqual(
			frappe.db.count("Stock Ledger Entry", {"voucher_type": "Sales Invoice", "voucher_no": si_name}),
			0,
		)
		self.assertEqual(
			frappe.db.count("Payment Ledger Entry", {"voucher_type": "Sales Invoice", "voucher_no": si_name}),
			0,
		)

	# ------------------------------------------------------------------
	# Test 9: Runs safely inside strict_sync_transaction(forbid_inner_commit=True)
	# ------------------------------------------------------------------
	def test_works_inside_strict_sync_transaction_with_forbid_inner_commit(self) -> None:
		# Verify full POS Invoice creation + 1:1 consolidation + pre-commit fence inside
		# strict_sync_transaction(forbid_inner_commit=True):
		# - ZERO SyncTransactionCommitError occurs during consolidation
		# - On FencingLostError at end of tx, ALL ERPNext accounting/stock writes roll back cleanly
		created: dict[str, str] = {}

		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(
				max_statement_time=30,
				idle_tx_timeout=60,
				forbid_inner_commit=True,
			):
				sale_inv = self._create_pos_invoice(
					qty=1,
					rate=250.0,
					posting_date="2026-10-18",
					posting_time="11:00:00",
					skip_auto_consolidate=True,
				)
				res = consolidate_single_pos_invoice_in_tx(
					sale_inv.name,
					posting_date="2026-10-18",
					posting_time="11:00:05",
					suppress_notifications=True,
					suppress_notify_update=True,
				)
				created["pos"] = sale_inv.name
				created["ml"] = res.merge_log
				created["si"] = res.consolidated_invoice

				# Confirm all ledgers exist inside the open fenced tx before fencing check
				self.assertGreater(
					frappe.db.count("GL Entry", {"voucher_type": "Sales Invoice", "voucher_no": res.consolidated_invoice}),
					0,
				)
				self.assertGreater(
					frappe.db.count("Stock Ledger Entry", {"voucher_type": "Sales Invoice", "voucher_no": res.consolidated_invoice}),
					0,
				)
				self.assertEqual(
					frappe.db.get_value("POS Invoice", sale_inv.name, "consolidated_invoice"),
					res.consolidated_invoice,
				)

				# Simulate lost Stage 3 lease fence -> must roll back 100% of ERPNext writes
				execute_fenced_update(
					"UPDATE `tabBranch Sync Inbox` SET `status` = 'PROCESSED' WHERE `name` = %s",
					(f"NON-EXISTENT-{uuid.uuid4().hex[:8]}",),
					expected_rows=1,
					context="phase1c_fence_rollback_test",
				)

		# After FencingLostError, 100% of ERPNext docs and ledgers must be rolled back
		self.assertFalse(frappe.db.exists("POS Invoice", created["pos"]))
		self.assertFalse(frappe.db.exists("POS Invoice Merge Log", created["ml"]))
		self.assertFalse(frappe.db.exists("Sales Invoice", created["si"]))
		self.assertEqual(
			frappe.db.count("GL Entry", {"voucher_type": "Sales Invoice", "voucher_no": created["si"]}),
			0,
		)
		self.assertEqual(
			frappe.db.count("Stock Ledger Entry", {"voucher_type": "Sales Invoice", "voucher_no": created["si"]}),
			0,
		)

	# ------------------------------------------------------------------
	# Test 10: POS Exchange atomic workflow compatibility (savepoint not broken by commit!)
	# ------------------------------------------------------------------
	def test_pos_exchange_exact_exchange_preserves_atomicity_and_consolidation(self) -> None:
		from jahan_kodak.api.pos_exchange.service import process_exchange

		# Ensure Standard Selling price exists in this rolled-back tx so replacement rate matches original
		frappe.get_doc(
			{
				"doctype": "Item Price",
				"item_code": ITEM_CODE,
				"price_list": "Standard Selling",
				"price_list_rate": 100.0,
				"selling": 1,
			}
		).insert(ignore_permissions=True)

		orig_inv = self._create_pos_invoice(
			qty=1,
			rate=100.0,
			posting_date="2026-10-19",
			posting_time="10:00:00",
			skip_auto_consolidate=False,
		)
		orig_si = frappe.db.get_value("POS Invoice", orig_inv.name, "consolidated_invoice")
		self.assertTrue(orig_si)

		# Run process_exchange under a commit-detector to verify ZERO premature commits
		orig_commit = frappe.db.commit

		def _forbid_commit(*_a, **_kw):
			raise SyncTransactionCommitError("Unexpected commit during process_exchange")

		frappe.db.commit = _forbid_commit
		frappe.flags.is_syncing = True
		try:
			result = process_exchange(
				{
					"idempotency_key": f"P1C-EXC-{uuid.uuid4().hex[:10]}",
					"original_invoice": orig_inv.name,
					"current_pos_profile": POS_PROFILE,
					"return_items": [{"item_code": ITEM_CODE, "qty": 1}],
					"new_items": [{"item_code": ITEM_CODE, "qty": 1}],
					"payments": [],
				}
			)
		finally:
			frappe.db.commit = orig_commit
			frappe.flags.is_syncing = False

		self.assertEqual(result.get("status"), "success")
		exc_doc = frappe.get_doc("POS Exchange", result["exchange_id"])
		self.assertTrue(exc_doc.return_invoice)
		self.assertTrue(exc_doc.replacement_invoice)

		ret_si = frappe.db.get_value("POS Invoice", exc_doc.return_invoice, "consolidated_invoice")
		rep_si = frappe.db.get_value("POS Invoice", exc_doc.replacement_invoice, "consolidated_invoice")
		self.assertTrue(ret_si)
		self.assertTrue(rep_si)
		self.assertEqual(frappe.db.get_value("Sales Invoice", ret_si, "return_against"), orig_si)
