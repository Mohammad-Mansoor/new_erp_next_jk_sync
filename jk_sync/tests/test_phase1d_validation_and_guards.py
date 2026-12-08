"""Phase 1D tests: Option 2A single-warehouse pre-submission validation, Refinements #1 & #4,
POS Exchange sales_handler warehouse authority, and is_branch_server() is_cloud guard.
"""

from __future__ import annotations

import copy
import uuid
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt

from erpnext.accounts.doctype.pos_invoice.pos_invoice import make_sales_return

from jahan_kodak.api.pos_exchange.sales_handler import create_replacement_invoice
from jahan_kodak.api.pos_exchange.service import process_exchange
from jk_sync.handlers.pos_invoice import handle_pos_invoice
from jk_sync.sync.events import autoname_with_branch, is_branch_server, on_pos_invoice_submit
from jk_sync.sync.validators import (
	MultiWarehouseNotAllowedError,
	WarehouseValidationError,
	validate_pos_single_warehouse,
)


COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
ITEM_STOCK = "_Test Exch Item A"
POS_PROFILE_A = "Kabul Cash Register"
WAREHOUSE_A = "Kabul Center - JK"
POS_PROFILE_B = "Karte naw branch"
WAREHOUSE_B = "Karteh Naw - JK"


class TestPhase1DValidationAndGuards(FrappeTestCase):
	"""All tests run inside a rolled-back transaction so development.localhost stays untouched."""

	def setUp(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.db.rollback()
		frappe.clear_document_cache("Branch Sync Config", "Branch Sync Config")

	def tearDown(self) -> None:
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.set_user("Administrator")
		if getattr(frappe.db, "_conn", None) and getattr(frappe.db._conn, "open", False):
			frappe.db.rollback()
		frappe.clear_document_cache("Branch Sync Config", "Branch Sync Config")

	def _ensure_item(self, item_code: str, *, is_stock_item: int = 1) -> str:
		if not frappe.db.exists("Item", item_code):
			item_group = frappe.db.get_value("Item", ITEM_STOCK, "item_group") or "All Item Groups"
			stock_uom = frappe.db.get_value("Item", ITEM_STOCK, "stock_uom") or "Nos"
			frappe.get_doc(
				{
					"doctype": "Item",
					"item_code": item_code,
					"item_name": item_code,
					"item_group": item_group,
					"stock_uom": stock_uom,
					"is_stock_item": is_stock_item,
					"is_sales_item": 1,
					"standard_rate": 100.0,
				}
			).insert(ignore_permissions=True)
		return item_code

	def _build_pos_invoice(
		self,
		*,
		pos_profile: str = POS_PROFILE_A,
		items: list[dict] | None = None,
		posting_date: str = "2026-10-20",
		posting_time: str = "10:15:00",
	):
		inv = frappe.new_doc("POS Invoice")
		inv.company = COMPANY
		inv.customer = CUSTOMER
		inv.pos_profile = pos_profile
		inv.is_pos = 1
		inv.set_posting_time = 1
		inv.posting_date = posting_date
		inv.posting_time = posting_time

		rows = items or [
			{
				"item_code": ITEM_STOCK,
				"qty": 1,
				"rate": 100.0,
				"warehouse": WAREHOUSE_A if pos_profile == POS_PROFILE_A else WAREHOUSE_B,
			}
		]
		for row in rows:
			inv.append("items", row)

		inv.set_missing_values()
		inv.calculate_taxes_and_totals()
		inv.set("payments", [])
		inv.append("payments", {"mode_of_payment": "Cash", "amount": flt(inv.rounded_total or inv.grand_total)})
		return inv

	def _submit_pos_invoice(
		self,
		*,
		pos_profile: str = POS_PROFILE_A,
		items: list[dict] | None = None,
		skip_auto_consolidate: bool = True,
		is_syncing: bool = True,
	):
		prev_skip = getattr(frappe.flags, "skip_pos_auto_consolidation", False)
		prev_syncing = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.skip_pos_auto_consolidation = skip_auto_consolidate
		frappe.flags.is_syncing = is_syncing
		try:
			inv = self._build_pos_invoice(pos_profile=pos_profile, items=items)
			inv.insert(ignore_permissions=True)
			inv.submit()
			return inv
		finally:
			frappe.flags.skip_pos_auto_consolidation = prev_skip
			frappe.flags.is_syncing = prev_syncing

	# ------------------------------------------------------------------
	# Test 1: is_branch_server() is_cloud guard
	# ------------------------------------------------------------------
	def test_01_is_branch_server_respects_is_cloud_flag(self) -> None:
		def _set_config(*, is_cloud: int, branch_id: str, cloud_url: str) -> None:
			for field, val in (("is_cloud", is_cloud), ("branch_id", branch_id), ("cloud_url", cloud_url)):
				frappe.db.set_single_value("Branch Sync Config", field, val, update_modified=False)
			frappe.clear_document_cache("Branch Sync Config", "Branch Sync Config")

		# Branch mode with branch_id + cloud_url -> True
		_set_config(is_cloud=0, branch_id="BR01", cloud_url="https://cloud.example.com")
		self.assertTrue(is_branch_server())

		# Cloud mode even WITH branch_id + cloud_url populated -> MUST be False!
		_set_config(is_cloud=1, branch_id="BR01", cloud_url="https://cloud.example.com")
		self.assertFalse(is_branch_server())

		# Verify events.py hooks become complete no-ops on Cloud (no branch autoname prefix, no Outbox insert)
		outbox_before = frappe.db.count("Branch Sync Outbox")
		dummy_doc = frappe._dict({"doctype": "POS Invoice", "name": "CLOUD-TEST-001", "as_dict": lambda: {"name": "CLOUD-TEST-001"}})
		autoname_with_branch(dummy_doc, "autoname")
		self.assertEqual(dummy_doc.name, "CLOUD-TEST-001")
		on_pos_invoice_submit(dummy_doc, "on_submit")
		self.assertEqual(frappe.db.count("Branch Sync Outbox"), outbox_before)

		# Missing branch_id or cloud_url in non-cloud mode -> False
		_set_config(is_cloud=0, branch_id="", cloud_url="https://cloud.example.com")
		self.assertFalse(is_branch_server())

		_set_config(is_cloud=0, branch_id="BR01", cloud_url="")
		self.assertFalse(is_branch_server())

	# ------------------------------------------------------------------
	# Test 2: Valid single-warehouse sale & service-only invoice pass
	# ------------------------------------------------------------------
	def test_02_local_single_warehouse_sale_and_service_only_pass(self) -> None:
		sale = self._submit_pos_invoice(pos_profile=POS_PROFILE_A)
		self.assertEqual(sale.docstatus, 1)
		self.assertEqual(validate_pos_single_warehouse(sale), WAREHOUSE_A)

		svc_code = self._ensure_item(f"_Test_P1D_Svc_{uuid.uuid4().hex[:6]}", is_stock_item=0)
		svc_inv = self._submit_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[{"item_code": svc_code, "qty": 1, "rate": 50.0}],
		)
		self.assertEqual(svc_inv.docstatus, 1)
		self.assertIsNone(validate_pos_single_warehouse(svc_inv))

	# ------------------------------------------------------------------
	# Test 3: Multi-warehouse, wrong warehouse, target_warehouse, and before_submit guard
	# ------------------------------------------------------------------
	def test_03_local_multi_warehouse_wrong_warehouse_and_target_warehouse_rejected(self) -> None:
		item_b = self._ensure_item(f"_Test_P1D_ItemB_{uuid.uuid4().hex[:6]}", is_stock_item=1)

		# Case A: Two items spanning Warehouse A + Warehouse B -> rejected on validate
		multi_inv = self._build_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[
				{"item_code": ITEM_STOCK, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
				{"item_code": item_b, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_B},
			],
		)
		with self.assertRaises(MultiWarehouseNotAllowedError):
			multi_inv.insert(ignore_permissions=True)

		# Case B: Single warehouse B under POS Profile A (expects Warehouse A) -> rejected
		wrong_wh_inv = self._build_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[{"item_code": ITEM_STOCK, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_B}],
		)
		with self.assertRaises(MultiWarehouseNotAllowedError):
			wrong_wh_inv.insert(ignore_permissions=True)

		# Case C: Non-empty target_warehouse -> rejected
		target_wh_inv = self._build_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[
				{
					"item_code": ITEM_STOCK,
					"qty": 1,
					"rate": 100.0,
					"warehouse": WAREHOUSE_A,
					"target_warehouse": WAREHOUSE_B,
				}
			],
		)
		with self.assertRaises(MultiWarehouseNotAllowedError):
			target_wh_inv.insert(ignore_permissions=True)

		# Case D: Draft saved with ignore_validate=True still rejected by before_submit hook
		draft_bypass = self._build_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[{"item_code": ITEM_STOCK, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_B}],
		)
		draft_bypass.flags.ignore_validate = True
		draft_bypass.insert(ignore_permissions=True)
		self.assertEqual(draft_bypass.docstatus, 0)
		with self.assertRaises(MultiWarehouseNotAllowedError):
			draft_bypass.submit()
		self.assertEqual(frappe.db.get_value("POS Invoice", draft_bypass.name, "docstatus"), 0)

	def _ensure_open_pos_opening_entry(self, pos_profile: str) -> None:
		existing = frappe.get_all(
			"POS Opening Entry",
			filters={"pos_profile": pos_profile, "status": "Open", "docstatus": 1},
			limit=1,
		)
		if existing:
			return
		prev_syncing = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			poe = frappe.new_doc("POS Opening Entry")
			poe.company = COMPANY
			poe.pos_profile = pos_profile
			poe.user = frappe.session.user
			poe.period_start_date = frappe.utils.now_datetime()
			poe.append("balance_details", {"mode_of_payment": "Cash", "opening_amount": 0})
			poe.insert(ignore_permissions=True)
			poe.submit()
		finally:
			frappe.flags.is_syncing = prev_syncing

	# ------------------------------------------------------------------
	# Test 4: Option 2A cross-floor return preserved & mismatched return rejected
	# ------------------------------------------------------------------
	def test_04_cross_floor_return_preserved_and_mismatched_return_rejected(self) -> None:
		self._ensure_open_pos_opening_entry(POS_PROFILE_B)
		orig = self._submit_pos_invoice(pos_profile=POS_PROFILE_A)

		# Valid cross-floor return: processed under POS Profile B (Warehouse B), returning to Warehouse A (original)
		frappe.flags.skip_pos_auto_consolidation = True
		frappe.flags.is_syncing = True
		ret_valid = make_sales_return(orig.name)
		ret_valid.pos_profile = POS_PROFILE_B
		ret_valid.items[0].qty = -1
		ret_valid.items[0].warehouse = WAREHOUSE_A
		ret_valid.write_off_amount = 0
		ret_valid.change_amount = 0
		ret_valid.set_missing_values()
		ret_valid.calculate_taxes_and_totals()
		target_total = flt(ret_valid.rounded_total or ret_valid.grand_total)
		ret_valid.set("payments", [])
		ret_valid.paid_amount = 0
		ret_valid.append("payments", {"mode_of_payment": "Cash", "amount": target_total})
		ret_valid.paid_amount = target_total
		ret_valid.insert(ignore_permissions=True)
		ret_valid.submit()
		self.assertEqual(ret_valid.docstatus, 1)
		self.assertEqual(ret_valid.items[0].warehouse, WAREHOUSE_A)
		self.assertEqual(validate_pos_single_warehouse(ret_valid), WAREHOUSE_A)

		# Invalid return against orig: tries to return into Warehouse B instead of original Warehouse A
		orig2 = self._submit_pos_invoice(pos_profile=POS_PROFILE_A)
		ret_bad = make_sales_return(orig2.name)
		ret_bad.pos_profile = POS_PROFILE_B
		ret_bad.items[0].qty = -1
		ret_bad.items[0].warehouse = WAREHOUSE_B
		ret_bad.write_off_amount = 0
		ret_bad.change_amount = 0
		ret_bad.set_missing_values()
		ret_bad.calculate_taxes_and_totals()
		target_total2 = flt(ret_bad.rounded_total or ret_bad.grand_total)
		ret_bad.set("payments", [])
		ret_bad.paid_amount = 0
		ret_bad.append("payments", {"mode_of_payment": "Cash", "amount": target_total2})
		ret_bad.paid_amount = target_total2
		with self.assertRaises(MultiWarehouseNotAllowedError):
			ret_bad.insert(ignore_permissions=True)

	# ------------------------------------------------------------------
	# Test 5: Legacy multi-warehouse original return rejection + missing original DoesNotExistError
	# ------------------------------------------------------------------
	def test_05_legacy_multi_warehouse_original_rejected_and_missing_original_retryable(self) -> None:
		item_b = self._ensure_item(f"_Test_P1D_LegB_{uuid.uuid4().hex[:6]}", is_stock_item=1)

		# Create a valid 2-item submitted invoice, then directly simulate a legacy multi-WH row in DB
		legacy_orig = self._submit_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[
				{"item_code": ITEM_STOCK, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
				{"item_code": item_b, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
			],
		)
		frappe.db.sql(
			"UPDATE `tabPOS Invoice Item` SET warehouse = %s WHERE name = %s",
			(WAREHOUSE_B, legacy_orig.items[1].name),
		)
		frappe.clear_document_cache("POS Invoice", legacy_orig.name)

		# Even a 1-item return against the legacy multi-WH original must raise explicit Legacy rejection
		ret_legacy = make_sales_return(legacy_orig.name)
		ret_legacy.items = [ret_legacy.items[0]]
		ret_legacy.items[0].qty = -1
		ret_legacy.items[0].warehouse = WAREHOUSE_A
		with self.assertRaises(MultiWarehouseNotAllowedError) as ctx:
			validate_pos_single_warehouse(ret_legacy)
		self.assertIn("Legacy compatibility rejection", str(ctx.exception))

		# Out-of-order return referencing a missing original POS Invoice -> frappe.DoesNotExistError (retryable!)
		orphan_ret = frappe._dict(
			{
				"doctype": "POS Invoice",
				"is_return": 1,
				"return_against": f"MISSING-ORIG-{uuid.uuid4().hex[:8]}",
				"pos_profile": POS_PROFILE_A,
				"items": [
					frappe._dict({"idx": 1, "item_code": ITEM_STOCK, "qty": -1, "stock_qty": -1, "warehouse": WAREHOUSE_A})
				],
				"packed_items": [],
			}
		)
		with self.assertRaises(frappe.DoesNotExistError):
			validate_pos_single_warehouse(orphan_ret, is_synced=True)

	# ------------------------------------------------------------------
	# Test 6: Refinement #4 — actual packed_items[].warehouse (no silent parent fallback)
	# ------------------------------------------------------------------
	def test_06_refinement4_product_bundle_actual_packed_items_warehouse_validated(self) -> None:
		suffix = uuid.uuid4().hex[:6]
		parent_bundle_item = self._ensure_item(f"_Test_P1D_Bundle_{suffix}", is_stock_item=0)
		comp_a = self._ensure_item(f"_Test_P1D_CompA_{suffix}", is_stock_item=1)
		comp_b = self._ensure_item(f"_Test_P1D_CompB_{suffix}", is_stock_item=1)

		frappe.get_doc(
			{
				"doctype": "Product Bundle",
				"new_item_code": parent_bundle_item,
				"items": [
					{"item_code": comp_a, "qty": 1},
					{"item_code": comp_b, "qty": 2},
				],
			}
		).insert(ignore_permissions=True)

		# Case A: Valid Product Bundle sale — packed_items generated with Warehouse A -> PASSES
		bundle_inv = self._submit_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[{"item_code": parent_bundle_item, "qty": 1, "rate": 250.0, "warehouse": WAREHOUSE_A}],
		)
		self.assertEqual(bundle_inv.docstatus, 1)
		self.assertEqual(len(bundle_inv.packed_items), 2)
		self.assertEqual(validate_pos_single_warehouse(bundle_inv), WAREHOUSE_A)

		# Case B: Blank packed_items[0].warehouse while parent items[0].warehouse == WAREHOUSE_A
		# MUST FAIL with WarehouseValidationError (no silent substitution from parent item!)
		blank_packed_doc = frappe.copy_doc(bundle_inv)
		blank_packed_doc.items[0].warehouse = WAREHOUSE_A
		blank_packed_doc.packed_items[0].warehouse = ""
		with self.assertRaises(WarehouseValidationError) as ctx_blank:
			validate_pos_single_warehouse(blank_packed_doc)
		self.assertIn("Packed Item Row", str(ctx_blank.exception))

		# Case C: Mismatched packed_items[1].warehouse == WAREHOUSE_B while parent == WAREHOUSE_A -> REJECTED
		mixed_packed_doc = frappe.copy_doc(bundle_inv)
		mixed_packed_doc.items[0].warehouse = WAREHOUSE_A
		mixed_packed_doc.packed_items[0].warehouse = WAREHOUSE_A
		mixed_packed_doc.packed_items[1].warehouse = WAREHOUSE_B
		with self.assertRaises(MultiWarehouseNotAllowedError):
			validate_pos_single_warehouse(mixed_packed_doc)

		# Case D: Product Bundle with no packed_items populated -> REJECTED
		empty_packed_doc = frappe.copy_doc(bundle_inv)
		empty_packed_doc.set("packed_items", [])
		with self.assertRaises(WarehouseValidationError) as ctx_empty:
			validate_pos_single_warehouse(empty_packed_doc)
		self.assertIn("no generated Packed Items", str(ctx_empty.exception))

		# Case E: Packed item with non-empty target_warehouse -> REJECTED
		target_packed_doc = frappe.copy_doc(bundle_inv)
		target_packed_doc.packed_items[0].target_warehouse = WAREHOUSE_B
		with self.assertRaises(MultiWarehouseNotAllowedError):
			validate_pos_single_warehouse(target_packed_doc)

	# ------------------------------------------------------------------
	# Test 7: Refinement #1 — synced POS Invoice validated BEFORE insert/submit
	# ------------------------------------------------------------------
	def test_07_refinement1_synced_pos_invoice_validated_before_insert_and_submit(self) -> None:
		item_b = self._ensure_item(f"_Test_P1D_SyncB_{uuid.uuid4().hex[:6]}", is_stock_item=1)

		# Build a realistic template payload from a valid in-memory POS Invoice
		template = self._build_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[
				{"item_code": ITEM_STOCK, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
				{"item_code": item_b, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
			],
		)
		base_dict = template.as_dict()
		base_dict["docstatus"] = 0

		# Case A: Invalid multi-warehouse synced payload -> MUST fail BEFORE insert/submit
		bad_name = f"BR01-P1D-BAD-{uuid.uuid4().hex[:8]}"
		bad_dict = copy.deepcopy(base_dict)
		bad_dict["name"] = bad_name
		bad_dict["items"][0]["warehouse"] = WAREHOUSE_A
		bad_dict["items"][1]["warehouse"] = WAREHOUSE_B

		si_before = frappe.db.count("Sales Invoice")
		ml_before = frappe.db.count("POS Invoice Merge Log")
		gle_before = frappe.db.count("GL Entry")
		sle_before = frappe.db.count("Stock Ledger Entry")

		frappe.flags.is_syncing = True
		frappe.flags.skip_pos_auto_consolidation = False
		with self.assertRaises(MultiWarehouseNotAllowedError) as ctx_sync:
			handle_pos_invoice({"doc": bad_dict})
		self.assertIn("Synced POS Invoice", str(ctx_sync.exception))

		# Zero partial documents or ledger entries created!
		self.assertFalse(frappe.db.exists("POS Invoice", bad_name))
		self.assertEqual(frappe.db.count("Sales Invoice"), si_before)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_before)
		self.assertEqual(frappe.db.count("GL Entry"), gle_before)
		self.assertEqual(frappe.db.count("Stock Ledger Entry"), sle_before)

		# Case B: Synced Product Bundle with blank packed_items[].warehouse -> fails BEFORE insert!
		suffix = uuid.uuid4().hex[:6]
		parent_bundle_item = self._ensure_item(f"_Test_P1D_SyncBundle_{suffix}", is_stock_item=0)
		comp_a = self._ensure_item(f"_Test_P1D_SyncCompA_{suffix}", is_stock_item=1)
		frappe.get_doc(
			{
				"doctype": "Product Bundle",
				"new_item_code": parent_bundle_item,
				"items": [{"item_code": comp_a, "qty": 1}],
			}
		).insert(ignore_permissions=True)

		bundle_tpl = self._build_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[{"item_code": parent_bundle_item, "qty": 1, "rate": 120.0, "warehouse": WAREHOUSE_A}],
		)
		bundle_tpl.update_packing_list()
		bad_bundle_name = f"BR01-P1D-BADB-{uuid.uuid4().hex[:8]}"
		bad_bundle_dict = bundle_tpl.as_dict()
		bad_bundle_dict["name"] = bad_bundle_name
		bad_bundle_dict["docstatus"] = 0
		bad_bundle_dict["items"][0]["warehouse"] = WAREHOUSE_A
		bad_bundle_dict["packed_items"][0]["warehouse"] = ""  # Refinement #4 trap!

		with self.assertRaises(WarehouseValidationError):
			handle_pos_invoice({"doc": bad_bundle_dict})
		self.assertFalse(frappe.db.exists("POS Invoice", bad_bundle_name))

		# Case C: Valid single-warehouse synced POS Invoice -> succeeds cleanly!
		good_name = f"BR01-P1D-GOOD-{uuid.uuid4().hex[:8]}"
		good_dict = copy.deepcopy(base_dict)
		good_dict["name"] = good_name
		frappe.flags.skip_pos_auto_consolidation = True
		handle_pos_invoice({"doc": good_dict})
		self.assertTrue(frappe.db.exists("POS Invoice", good_name))
		self.assertEqual(frappe.db.get_value("POS Invoice", good_name, "docstatus"), 1)

	# ------------------------------------------------------------------
	# Test 8: sales_handler.py Option 2A enforcement + cross-floor POS Exchange
	# ------------------------------------------------------------------
	def test_08_sales_handler_enforces_pos_profile_warehouse_and_cross_floor_exchange(self) -> None:
		frappe.get_doc(
			{
				"doctype": "Item Price",
				"item_code": ITEM_STOCK,
				"price_list": "Standard Selling",
				"price_list_rate": 100.0,
				"selling": 1,
			}
		).insert(ignore_permissions=True)

		orig = self._submit_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[{"item_code": ITEM_STOCK, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A}],
			skip_auto_consolidate=False,
		)

		# Case A: Cross-warehouse override on new_items rejected immediately
		with self.assertRaises(MultiWarehouseNotAllowedError):
			create_replacement_invoice(
				orig,
				[{"item_code": ITEM_STOCK, "qty": 1, "warehouse": WAREHOUSE_B}],
				current_pos_profile=POS_PROFILE_A,
			)

		# Case B: target_warehouse on new_items rejected immediately
		with self.assertRaises(MultiWarehouseNotAllowedError):
			create_replacement_invoice(
				orig,
				[{"item_code": ITEM_STOCK, "qty": 1, "target_warehouse": WAREHOUSE_B}],
				current_pos_profile=POS_PROFILE_A,
			)

		# Case C: Omitted or matching warehouse enforces POS Profile warehouse
		rep_doc = create_replacement_invoice(
			orig,
			[{"item_code": ITEM_STOCK, "qty": 1}],
			current_pos_profile=POS_PROFILE_A,
		)
		self.assertEqual(rep_doc.set_warehouse, WAREHOUSE_A)
		self.assertEqual(rep_doc.items[0].warehouse, WAREHOUSE_A)

		# Case D: Full process_exchange() rejects cross-warehouse new_items cleanly with rollback
		exc_before = frappe.db.count("POS Exchange")
		pos_before = frappe.db.count("POS Invoice")
		frappe.flags.is_syncing = True
		with self.assertRaises(MultiWarehouseNotAllowedError):
			process_exchange(
				{
					"idempotency_key": f"P1D-BADEXC-{uuid.uuid4().hex[:8]}",
					"original_invoice": orig.name,
					"current_pos_profile": POS_PROFILE_A,
					"return_items": [{"item_code": ITEM_STOCK, "qty": 1}],
					"new_items": [{"item_code": ITEM_STOCK, "qty": 1, "warehouse": WAREHOUSE_B}],
					"payments": [],
				}
			)
		self.assertEqual(frappe.db.count("POS Exchange"), exc_before)
		self.assertEqual(frappe.db.count("POS Invoice"), pos_before)

		# Case E: Valid cross-floor POS Exchange (original sold on Profile A/WH A; exchanged on Profile B/WH B)
		# Return retains WH A (original sale); replacement uses Profile B's WH B. Both pass Option 2A!
		self._ensure_open_pos_opening_entry(POS_PROFILE_B)
		result = process_exchange(
			{
				"idempotency_key": f"P1D-XFLOOR-{uuid.uuid4().hex[:8]}",
				"original_invoice": orig.name,
				"current_pos_profile": POS_PROFILE_B,
				"return_items": [{"item_code": ITEM_STOCK, "qty": 1}],
				"new_items": [{"item_code": ITEM_STOCK, "qty": 1}],
				"payments": [],
			}
		)
		self.assertEqual(result.get("status"), "success")
		ret_doc = frappe.get_doc("POS Invoice", result["return_invoice"])
		new_doc = frappe.get_doc("POS Invoice", result["new_invoice"])
		self.assertEqual(ret_doc.items[0].warehouse, WAREHOUSE_A)
		self.assertEqual(new_doc.items[0].warehouse, WAREHOUSE_B)
		self.assertEqual(validate_pos_single_warehouse(ret_doc), WAREHOUSE_A)
		self.assertEqual(validate_pos_single_warehouse(new_doc), WAREHOUSE_B)

	# ------------------------------------------------------------------
	# Test 9: Serial and Batch Bundle warehouse mismatch rejected
	# ------------------------------------------------------------------
	def test_09_serial_and_batch_bundle_warehouse_mismatch_rejected(self) -> None:
		sbb_doc = frappe._dict(
			{
				"doctype": "POS Invoice",
				"is_return": 0,
				"pos_profile": POS_PROFILE_A,
				"items": [
					frappe._dict(
						{
							"idx": 1,
							"item_code": ITEM_STOCK,
							"qty": 1,
							"stock_qty": 1,
							"warehouse": WAREHOUSE_A,
							"serial_and_batch_bundle": "SABB-MISMATCH-TEST",
						}
					)
				],
				"packed_items": [],
			}
		)
		real_get_value = frappe.db.get_value

		def _fake_get_value(doctype, filters=None, fieldname=None, *args, **kwargs):
			if doctype == "Serial and Batch Bundle" and filters == "SABB-MISMATCH-TEST":
				return WAREHOUSE_B
			return real_get_value(doctype, filters, fieldname, *args, **kwargs)

		with patch.object(frappe.db, "get_value", side_effect=_fake_get_value):
			with self.assertRaises(MultiWarehouseNotAllowedError) as ctx:
				validate_pos_single_warehouse(sbb_doc)
		self.assertIn("Serial and Batch Bundle", str(ctx.exception))

	# ------------------------------------------------------------------
	# Test 10: Standalone return uses POS Profile warehouse + handle_pos_exchange guard
	# ------------------------------------------------------------------
	def test_10_standalone_return_and_pos_exchange_handler_guard(self) -> None:
		from jk_sync.handlers.pos_exchange import handle_pos_exchange

		# Standalone return (is_return=1, return_against=None) must match POS Profile.warehouse
		standalone_ok = frappe._dict(
			{
				"doctype": "POS Invoice",
				"is_return": 1,
				"return_against": None,
				"pos_profile": POS_PROFILE_A,
				"items": [
					frappe._dict({"idx": 1, "item_code": ITEM_STOCK, "qty": -1, "stock_qty": -1, "warehouse": WAREHOUSE_A})
				],
				"packed_items": [],
			}
		)
		self.assertEqual(validate_pos_single_warehouse(standalone_ok), WAREHOUSE_A)

		standalone_bad = copy.deepcopy(standalone_ok)
		standalone_bad["items"][0]["warehouse"] = WAREHOUSE_B
		with self.assertRaises(MultiWarehouseNotAllowedError):
			validate_pos_single_warehouse(standalone_bad)

		# Defensive guard in handle_pos_exchange when payload carries a POS Invoice
		bad_name = f"BR01-P1D-EXCH-BAD-{uuid.uuid4().hex[:8]}"
		tpl = self._build_pos_invoice(
			pos_profile=POS_PROFILE_A,
			items=[{"item_code": ITEM_STOCK, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_B}],
		)
		bad_payload = tpl.as_dict()
		bad_payload["name"] = bad_name
		bad_payload["docstatus"] = 0

		frappe.flags.is_syncing = True
		with self.assertRaises(MultiWarehouseNotAllowedError):
			handle_pos_exchange({"doc": bad_payload})
		self.assertFalse(frappe.db.exists("POS Invoice", bad_name))

