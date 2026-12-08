"""Phase 1D Option 2A single-warehouse pre-submission validation for POS Invoices.

Implements:
- Option 2A single-warehouse policy across Local checkout, POS Exchange, Desk/API, and
  Cloud synchronized POS Invoices.
- User Refinement #1: validates synchronized invoices BEFORE submission (never after
  submission) so invalid or legacy multi-warehouse invoices cannot generate partial
  stock/accounting entries before dead-letter triage.
- User Refinement #4: validates actual ``packed_items[].warehouse`` for Product Bundles
  without silently substituting the parent item's warehouse when a packed item's warehouse
  is missing, inconsistent, or unauthorized.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import frappe
from frappe import _
from frappe.utils import cint, flt


class WarehouseValidationError(frappe.ValidationError):
	"""Base validation error for Option 2A POS Invoice warehouse invariants."""


class MultiWarehouseNotAllowedError(WarehouseValidationError):
	"""Raised when a POS Invoice violates single-warehouse isolation (routable to DEAD_LETTER)."""


@dataclass(frozen=True)
class StockWarehouseRow:
	source_table: str
	row_idx: int
	item_code: str
	warehouse: str | None
	serial_and_batch_bundle: str | None


def _is_product_bundle(item_code: str) -> bool:
	if not item_code:
		return False
	return bool(frappe.db.exists("Product Bundle", {"new_item_code": item_code, "disabled": 0}))


def _is_stock_item(item_code: str) -> bool:
	if not item_code:
		return False
	return bool(cint(frappe.get_cached_value("Item", item_code, "is_stock_item")))


def _collect_authoritative_stock_rows(doc: Any) -> list[StockWarehouseRow]:
	"""Collect actual ERPNext stock-posting rows from ``items`` and ``packed_items``.

	Refinement #4:
	- For Product Bundle parent items, inspect ONLY the actual ``packed_items`` rows that
	  ERPNext uses to generate Stock Ledger Entries — NEVER fall back to the parent item's
	  ``warehouse`` if ``packed_item.warehouse`` is missing.
	- Reject any non-empty ``target_warehouse`` on either ``items`` or ``packed_items``.
	- Non-stock items and zero-quantity rows are ignored (service-only invoices return ``[]``).
	"""
	items = list(doc.get("items") or [])
	packed_items = list(doc.get("packed_items") or [])

	for idx, row in enumerate(items, start=1):
		if row.get("target_warehouse"):
			frappe.throw(
				_("Row #{0} ({1}): Target Warehouse {2} is not allowed on POS Invoices.").format(
					row.get("idx") or idx,
					frappe.bold(row.get("item_code") or ""),
					frappe.bold(row.get("target_warehouse")),
				),
				exc=MultiWarehouseNotAllowedError,
			)

	for idx, p_row in enumerate(packed_items, start=1):
		if p_row.get("target_warehouse"):
			frappe.throw(
				_("Packed Item Row #{0} ({1}): Target Warehouse {2} is not allowed on POS Invoices.").format(
					p_row.get("idx") or idx,
					frappe.bold(p_row.get("item_code") or ""),
					frappe.bold(p_row.get("target_warehouse")),
				),
				exc=MultiWarehouseNotAllowedError,
			)

	stock_rows: list[StockWarehouseRow] = []
	matched_packed_ids: set[int] = set()
	for idx, item_row in enumerate(items, start=1):
		item_code = item_row.get("item_code")
		if not item_code:
			continue

		if _is_product_bundle(item_code):
			# Match packed items belonging to this parent item row
			row_name = item_row.get("name")
			matching_packed = [
				p
				for p in packed_items
				if p.get("parent_item") == item_code
				and (
					not row_name
					or not p.get("parent_detail_docname")
					or p.get("parent_detail_docname") == row_name
				)
			]
			if not matching_packed:
				# Bundle exists with non-zero qty but packed_items wasn't populated yet -> reject
				qty = flt(item_row.get("stock_qty") if item_row.get("stock_qty") not in (None, "") else item_row.get("qty"))
				if qty != 0:
					frappe.throw(
						_("Row #{0} ({1}): Product Bundle has no generated Packed Items to validate warehouses.").format(
							item_row.get("idx") or idx,
							frappe.bold(item_code),
						),
						exc=WarehouseValidationError,
					)
				continue

			for p_idx, p_row in enumerate(matching_packed, start=1):
				matched_packed_ids.add(id(p_row))
				p_item_code = p_row.get("item_code")
				if not _is_stock_item(p_item_code):
					continue
				if flt(p_row.get("qty")) == 0:
					continue
				# Refinement #4: strictly use p_row.warehouse — NEVER substitute item_row.warehouse!
				stock_rows.append(
					StockWarehouseRow(
						source_table="packed_items",
						row_idx=cint(p_row.get("idx") or p_idx),
						item_code=p_item_code,
						warehouse=(p_row.get("warehouse") or "").strip() or None,
						serial_and_batch_bundle=p_row.get("serial_and_batch_bundle") or None,
					)
				)
		else:
			if not _is_stock_item(item_code):
				continue
			qty = flt(item_row.get("stock_qty") if item_row.get("stock_qty") not in (None, "") else item_row.get("qty"))
			if qty == 0:
				continue
			stock_rows.append(
				StockWarehouseRow(
					source_table="items",
					row_idx=cint(item_row.get("idx") or idx),
					item_code=item_code,
					warehouse=(item_row.get("warehouse") or "").strip() or None,
					serial_and_batch_bundle=item_row.get("serial_and_batch_bundle") or None,
				)
			)

	# Defense-in-depth: also validate any unmatched non-zero stock rows present in packed_items
	for p_idx, p_row in enumerate(packed_items, start=1):
		if id(p_row) in matched_packed_ids:
			continue
		p_item_code = p_row.get("item_code")
		if not _is_stock_item(p_item_code):
			continue
		if flt(p_row.get("qty")) == 0:
			continue
		stock_rows.append(
			StockWarehouseRow(
				source_table="packed_items",
				row_idx=cint(p_row.get("idx") or p_idx),
				item_code=p_item_code,
				warehouse=(p_row.get("warehouse") or "").strip() or None,
				serial_and_batch_bundle=p_row.get("serial_and_batch_bundle") or None,
			)
		)

	return stock_rows


def extract_authoritative_stock_warehouses(doc: Any) -> set[str]:
	"""Return the set of distinct warehouses used by actual stock-posting rows on ``doc``.

	Raises ``WarehouseValidationError`` if any stock-posting row (including packed items)
	has a missing warehouse or a non-empty ``target_warehouse``.
	"""
	stock_rows = _collect_authoritative_stock_rows(doc)
	warehouses: set[str] = set()
	for row in stock_rows:
		if not row.warehouse:
			label = _("Packed Item Row #{0}").format(row.row_idx) if row.source_table == "packed_items" else _("Row #{0}").format(row.row_idx)
			frappe.throw(
				_("{0} ({1}): Warehouse is mandatory for stock items on POS Invoices.").format(
					label,
					frappe.bold(row.item_code),
				),
				exc=WarehouseValidationError,
			)
		warehouses.add(row.warehouse)
	return warehouses


def _resolve_expected_warehouse(doc: Any) -> str:
	"""Determine the single authorized warehouse for ``doc`` under Option 2A.

	- Ordinary sale (``is_return == 0``) or standalone return (``not return_against``):
	  authoritative warehouse is ``POS Profile.warehouse``.
	- Return against an original POS Invoice (``is_return == 1 and return_against``):
	  authoritative warehouse is the original invoice's single stock warehouse (preserving
	  cross-floor return stock & accounting parity). If the original POS Invoice does not
	  exist yet, raises ``frappe.DoesNotExistError`` so Cloud receivers treat out-of-order
	  return arrivals as retryable missing dependencies. If the original legacy invoice itself
	  spans multiple warehouses, raises ``MultiWarehouseNotAllowedError`` explicitly for
	  deliberate legacy triage rather than silently accepting mixed warehouses.
	"""
	is_return = cint(doc.get("is_return"))
	return_against = doc.get("return_against")

	if is_return and return_against:
		if not frappe.db.exists("POS Invoice", return_against):
			frappe.throw(
				_("Original POS Invoice {0} referenced by return does not exist.").format(
					frappe.bold(return_against)
				),
				exc=frappe.DoesNotExistError,
			)
		orig_doc = frappe.get_doc("POS Invoice", return_against)
		orig_warehouses = extract_authoritative_stock_warehouses(orig_doc)
		if len(orig_warehouses) > 1:
			frappe.throw(
				_(
					"Legacy compatibility rejection: original POS Invoice {0} spans multiple warehouses ({1}); "
					"return cannot be automatically validated under single-warehouse policy."
				).format(
					frappe.bold(return_against),
					", ".join(sorted(orig_warehouses)),
				),
				exc=MultiWarehouseNotAllowedError,
			)
		if len(orig_warehouses) == 1:
			return next(iter(orig_warehouses))

	pos_profile = doc.get("pos_profile")
	if not pos_profile:
		frappe.throw(
			_("POS Profile is required to determine the authorized warehouse."),
			exc=WarehouseValidationError,
		)

	profile_warehouse = frappe.db.get_value("POS Profile", pos_profile, "warehouse")
	if not profile_warehouse:
		frappe.throw(
			_("POS Profile {0} does not have a Warehouse configured.").format(frappe.bold(pos_profile)),
			exc=WarehouseValidationError,
		)
	return profile_warehouse


def validate_pos_single_warehouse(doc: Any, method: str | None = None, *, is_synced: bool = False) -> str | None:
	"""Validate Option 2A single-warehouse invariant on a POS Invoice BEFORE submission.

	Runs on BOTH local POS Invoices (via ``validate`` / ``before_submit`` hooks) AND
	synchronized Cloud POS Invoices (Refinement #1 — never skipped under ``is_syncing``).

	Returns the validated single authoritative warehouse name, or ``None`` for service-only
	invoices with zero stock-posting rows.
	"""
	stock_rows = _collect_authoritative_stock_rows(doc)
	if not stock_rows:
		return None

	# First verify every stock-posting row has an explicit warehouse (Refinement #4)
	for row in stock_rows:
		if not row.warehouse:
			label = (
				_("Packed Item Row #{0}").format(row.row_idx)
				if row.source_table == "packed_items"
				else _("Row #{0}").format(row.row_idx)
			)
			frappe.throw(
				_("{0} ({1}): Warehouse is mandatory for stock items on POS Invoices.").format(
					label,
					frappe.bold(row.item_code),
				),
				exc=WarehouseValidationError,
			)

	distinct_warehouses = {row.warehouse for row in stock_rows if row.warehouse}
	if len(distinct_warehouses) > 1:
		prefix = _("Synced POS Invoice") if (is_synced or getattr(frappe.flags, "is_syncing", False)) else _("POS Invoice")
		frappe.throw(
			_("{0} cannot span multiple stock warehouses ({1}). All items and packed items must use a single warehouse.").format(
				prefix,
				", ".join(sorted(distinct_warehouses)),
			),
			exc=MultiWarehouseNotAllowedError,
		)

	expected_warehouse = _resolve_expected_warehouse(doc)

	for row in stock_rows:
		if row.warehouse != expected_warehouse:
			label = (
				_("Packed Item Row #{0}").format(row.row_idx)
				if row.source_table == "packed_items"
				else _("Row #{0}").format(row.row_idx)
			)
			frappe.throw(
				_("{0} ({1}): Warehouse {2} does not match authorized warehouse {3}.").format(
					label,
					frappe.bold(row.item_code),
					frappe.bold(row.warehouse),
					frappe.bold(expected_warehouse),
				),
				exc=MultiWarehouseNotAllowedError,
			)

		if row.serial_and_batch_bundle:
			bundle_wh = frappe.db.get_value(
				"Serial and Batch Bundle",
				row.serial_and_batch_bundle,
				"warehouse",
			)
			if bundle_wh and bundle_wh != expected_warehouse:
				frappe.throw(
					_(
						"Serial and Batch Bundle {0} uses warehouse {1}, which does not match authorized warehouse {2}."
					).format(
						frappe.bold(row.serial_and_batch_bundle),
						frappe.bold(bundle_wh),
						frappe.bold(expected_warehouse),
					),
					exc=MultiWarehouseNotAllowedError,
				)

	return expected_warehouse


def validate_pos_single_warehouse_on_bypass_submit(doc: Any, method: str | None = None) -> str | None:
	"""Defense-in-depth ``before_validate`` hook for ``POS Invoice``.

	Frappe skips both ``validate`` and ``before_submit`` when ``doc.flags.ignore_validate`` is
	True, but still invokes ``before_validate``. Running Option 2A validation here when
	``_action == "submit"`` and ``ignore_validate`` is True closes that submission bypass without
	interfering with normal saves where ``POSInvoice.validate()`` populates ``packed_items`` first.
	"""
	if getattr(doc, "_action", None) == "submit" and getattr(doc.flags, "ignore_validate", False):
		return validate_pos_single_warehouse(doc, method=method)
	return None
