"""Phase 2.3 (Step 4) — End-to-End Integration Verification Suite on real MariaDB
(`development.localhost`).

Step 4A Scope:
- `_Stage3IntegrationTestBase`: unique disposable fixtures, Stage 1 HTTP/gzip/HMAC
  batch ingestion, strict tag-scoped parent/child cleanup, comprehensive 30-table
  baseline drift detection, and full in-memory Frappe flag restoration.
- Scenarios 1–4 (`TestPhase23Stage3ConsolidationFlows`):
  1. Multi-invoice 1:1 consolidation (same customer, shift, warehouse).
  2. Cross-floor return (Option 2A) and `POS Exchange` replacement isolation.
  3. Product Bundles: normal sale, linked return, and atomic rollback on failure.
  4. Accounting/stock ledger parity and zero reverse `Cloud Stock Sync Log` rows.

Protected production modules (`stage3.py`, `stage3_processor.py`, `stage3_worker.py`,
`stage2_processor.py`, `dependencies.py`, `hooks.py`, `jahan_kodak`), schemas, and
feature flags (`is_cloud=0`, `sync_v2_enabled=0`) remain strictly untouched.
"""

from __future__ import annotations

import gzip
import json
import uuid
from datetime import datetime
from typing import Any
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt
from frappe.utils.nestedset import rebuild_tree

from jk_sync.api.receiver import receive_sync_batch
from jk_sync.sync.dependencies import make_anchor_doc_key
from jk_sync.sync.stage1 import compute_batch_signature
from jk_sync.sync.stage2 import make_stage2_worker_id
from jk_sync.sync.stage2_worker import run_stage2_worker_pass
from jk_sync.sync.stage3 import make_stage3_group_key, make_stage3_worker_id
from jk_sync.sync.stage3_worker import run_stage3_worker_pass

COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
PARENT_WAREHOUSE = "All Warehouses - JK"

# 40 tables monitored for exact 0-delta baseline drift across every test.
# Note: `tabSeries` and InnoDB AUTO_INCREMENT counters are intentionally NOT
# monitored or reset because naming-series increments are expected irreversible
# side effects on `development.localhost`.
MONITORED_TABLES: tuple[str, ...] = (
	# Sync V2 tables (9)
	"tabBranch Sync Inbox",
	"jk_sync_stage3_group",
	"jk_sync_stage2_worker_lease",
	"jk_sync_branch_fairness",
	"jk_sync_branch_cursor",
	"jk_sync_dep_anchor",
	"jk_sync_dependency",
	"jk_sync_dep_recompute",
	"jk_sync_dlq_propagation",
	# Legacy / reverse stock sync tables (3)
	"tabCloud Branch Master",
	"tabBranch Sync Outbox",
	"tabCloud Stock Sync Log",
	# ERPNext POS, Sales, Exchange, Bundle & RIV documents (9)
	"tabPOS Opening Entry",
	"tabPOS Invoice",
	"tabPOS Exchange",
	"tabPOS Closing Entry",
	"tabPOS Invoice Merge Log",
	"tabSales Invoice",
	"tabStock Entry",
	"tabProduct Bundle",
	"tabRepost Item Valuation",
	# Key ERPNext child & derived tables (5)
	"tabPOS Invoice Reference",
	"tabSales Invoice Item",
	"tabPacked Item",
	"tabUOM Conversion Detail",
	"tabNotification Settings",
	# Ledgers & Stock Balance (4)
	"tabGL Entry",
	"tabStock Ledger Entry",
	"tabPayment Ledger Entry",
	"tabBin",
	# Disposable Master, User & Attachment tables (5)
	"tabWarehouse",
	"tabPOS Profile",
	"tabItem",
	"tabUser",
	"tabFile",
	# Frappe Diagnostic & Audit tables (4 global; tabError Log checked scoped to jk_sync/tag)
	"tabComment",
	"tabVersion",
	"tabActivity Log",
	"tabDeleted Document",
)


class _FakeRequest:
	"""Minimal request stub for invoking `receive_sync_batch()` over Stage 1 HTTP/HMAC."""

	def __init__(self, headers: dict[str, str], raw_body: bytes) -> None:
		self.headers = headers
		self._raw_body = raw_body

	def get_data(self) -> bytes:
		return self._raw_body


class _Stage3IntegrationTestBase(FrappeTestCase):
	"""Shared integration test foundation with resilient tag-scoped cleanup,
	39-table global drift checks + scoped Error Log check, and pre-existing
	protected-field verification.
	"""

	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")

		# Save all in-memory Frappe flags / DB limits that tests or ERPNext internals may mutate.
		self._saved_flags: dict[str, Any] = {
			"is_syncing": getattr(frappe.flags, "is_syncing", False),
			"skip_pos_auto_consolidation": getattr(frappe.flags, "skip_pos_auto_consolidation", False),
			"in_pos_consolidation": getattr(frappe.flags, "in_pos_consolidation", False),
			"dont_execute_stock_reposts": getattr(frappe.flags, "dont_execute_stock_reposts", False),
			"through_repost_item_valuation": getattr(frappe.flags, "through_repost_item_valuation", False),
		}
		self._saved_max_writes: int = getattr(frappe.db, "MAX_WRITES_PER_TRANSACTION", 200000)

		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.flags.dont_execute_stock_reposts = False
		frappe.flags.through_repost_item_valuation = False
		frappe.db.rollback()

		# Verify feature flags start disabled before any test activity.
		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0, "Branch Sync Config.is_cloud must remain 0")
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0, "Branch Sync Config.sync_v2_enabled must remain 0")

		# Capture clean pre-test baseline row counts and pre-existing protected fields
		# BEFORE creating any disposable fixtures.
		self.tag = uuid.uuid4().hex[:8].upper()
		self._baseline_counts = self._snapshot_table_counts()
		self._baseline_jk_error_logs = self._count_jk_sync_error_logs()
		self._baseline_protected = self._snapshot_protected_fields()

		self._branches: list[str] = []
		self._branch_secrets: dict[str, str] = {}
		self._users: list[str] = []
		self._warehouses: list[str] = []
		self._pos_profiles: list[str] = []
		self._items: list[str] = []
		self._product_bundles: list[str] = []
		self._stock_entries: list[str] = []
		self._openings: list[str] = []
		self._pos_invoices: list[str] = []
		self._pos_exchanges: list[str] = []
		self._closings: list[str] = []
		self._merge_logs: list[str] = []
		self._sales_invoices: list[str] = []
		self._event_ids: list[str] = []
		self._group_keys: list[str] = []
		self._anchor_keys: list[str] = []
		self._dlq_roots: list[tuple[str, str]] = []
		self._stage2_worker_ids: list[str] = []
		self._stage3_worker_ids: list[str] = []

	def tearDown(self) -> None:
		phase_errors: list[str] = []
		try:
			frappe.set_user("Administrator")
			if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
				frappe.db.connect()
			else:
				frappe.db.rollback()

			phase_errors = self._cleanup_disposable_records()
		except Exception as exc:
			phase_errors.append(f"unexpected_cleanup_driver_error: {exc!r}")
			try:
				frappe.db.rollback()
			except Exception:
				pass
		finally:
			self._restore_in_memory_flags()
			frappe.set_user("Administrator")

		# Always run diagnostics (feature flags, protected fields, 39-table drift, scoped Error Log)
		# even if cleanup had errors.
		diagnostic_errors: list[str] = []
		try:
			frappe.db.rollback()
			frappe.clear_document_cache("Branch Sync Config", "Branch Sync Config")
			cfg = frappe.get_single("Branch Sync Config")
			if int(cfg.is_cloud or 0) != 0:
				diagnostic_errors.append(f"Branch Sync Config.is_cloud mutated to {cfg.is_cloud!r}")
			if int(cfg.sync_v2_enabled or 0) != 0:
				diagnostic_errors.append(f"Branch Sync Config.sync_v2_enabled mutated to {cfg.sync_v2_enabled!r}")
		except Exception as exc:
			diagnostic_errors.append(f"feature_flag_check_failed: {exc!r}")

		try:
			after_protected = self._snapshot_protected_fields()
			if after_protected != self._baseline_protected:
				diagnostic_errors.append(
					f"protected_fields_changed: before={self._baseline_protected!r}, after={after_protected!r}"
				)
		except Exception as exc:
			diagnostic_errors.append(f"protected_field_check_failed: {exc!r}")

		try:
			after_counts = self._snapshot_table_counts()
			drifts = {
				tbl: (self._baseline_counts[tbl], after_counts[tbl])
				for tbl in MONITORED_TABLES
				if self._baseline_counts[tbl] != after_counts[tbl]
			}
			if drifts:
				diagnostic_errors.append(f"table_count_drift: {drifts!r}")
			after_err_logs = self._count_jk_sync_error_logs()
			if after_err_logs != self._baseline_jk_error_logs:
				diagnostic_errors.append(
					f"jk_sync_error_log_drift: before={self._baseline_jk_error_logs}, after={after_err_logs}"
				)
		except Exception as exc:
			diagnostic_errors.append(f"table_drift_check_failed: {exc!r}")

		all_errors = phase_errors + diagnostic_errors
		if all_errors:
			raise AssertionError(
				f"Step 4 teardown/integrity failure (tag={self.tag}): " + " | ".join(all_errors)
			)

	def _restore_in_memory_flags(self) -> None:
		for flag_name, flag_val in self._saved_flags.items():
			setattr(frappe.flags, flag_name, flag_val)
		frappe.db.MAX_WRITES_PER_TRANSACTION = self._saved_max_writes

	def _count_jk_sync_error_logs(self) -> int:
		return int(
			frappe.db.sql(
				"""
				SELECT COUNT(*)
				FROM `tabError Log`
				WHERE `method` LIKE %s
					OR `error` LIKE %s
					OR `error` LIKE %s
				""",
				("%jk_sync%", "%jk_sync%", f"%{self.tag}%"),
			)[0][0]
		)

	def _snapshot_table_counts(self) -> dict[str, int]:
		counts: dict[str, int] = {}
		for tbl in MONITORED_TABLES:
			counts[tbl] = int(frappe.db.sql(f"SELECT COUNT(*) FROM `{tbl}`")[0][0])
		return counts

	def _snapshot_protected_fields(self) -> dict[str, Any]:
		"""Capture pre-existing shared-master fields that ERPNext workflows can mutate in-place."""
		company_sales = frappe.db.sql(
			"SELECT `total_monthly_sales` FROM `tabCompany` WHERE `name` = %s",
			(COMPANY,),
		)
		wh_ns = frappe.db.sql(
			"SELECT `lft`, `rgt` FROM `tabWarehouse` WHERE `name` = %s",
			(PARENT_WAREHOUSE,),
		)
		return {
			"company_total_monthly_sales": flt(company_sales[0][0], 6) if company_sales else None,
			"parent_warehouse_lft": int(wh_ns[0][0]) if wh_ns else None,
			"parent_warehouse_rgt": int(wh_ns[0][1]) if wh_ns else None,
		}

	def _run_cleanup_phase(
		self,
		phase_name: str,
		fn,
		*,
		phase_errors: list[str],
		phase_ok: dict[str, bool],
		requires: tuple[str, ...] = (),
	) -> None:
		"""Run one logically independent cleanup phase in its own explicit transaction boundary.

		Each phase commits only its own disposable-record deletions so a failure in an unrelated
		phase cannot roll back already-completed safe cleanup. Dependent phases are skipped with
		an explicit diagnostic if a prerequisite phase failed.
		"""
		failed_prereqs = [req for req in requires if not phase_ok.get(req, False)]
		if failed_prereqs:
			phase_ok[phase_name] = False
			phase_errors.append(
				f"phase:{phase_name} skipped because prerequisite phase(s) failed: {failed_prereqs}"
			)
			return

		try:
			fn()
			frappe.db.commit()
			phase_ok[phase_name] = True
		except Exception as exc:
			phase_ok[phase_name] = False
			try:
				frappe.db.rollback()
			except Exception:
				pass
			phase_errors.append(f"phase:{phase_name} failed: {exc!r}")

	def _cleanup_disposable_records(self) -> list[str]:
		"""Delete ONLY records created under this test's unique tag in resilient, ordered phases."""
		phase_errors: list[str] = []
		phase_ok: dict[str, bool] = {}
		all_vouchers: list[str] = []
		bounded_tag_dash = f"%-{self.tag}-%"

		def _phase_1_discover_and_riv() -> None:
			# Discover Merge Logs & Sales Invoices generated for our disposable POS Invoices.
			if self._pos_invoices:
				pos_invs = tuple(self._pos_invoices)
				for (ml_name,) in frappe.db.sql(
					"""
					SELECT DISTINCT `parent`
					FROM `tabPOS Invoice Reference`
					WHERE `pos_invoice` IN %s AND `parenttype` = 'POS Invoice Merge Log'
					""",
					(pos_invs,),
				):
					if ml_name and ml_name not in self._merge_logs:
						self._merge_logs.append(ml_name)

				for (si_name,) in frappe.db.sql(
					"SELECT DISTINCT `parent` FROM `tabSales Invoice Item` WHERE `pos_invoice` IN %s",
					(pos_invs,),
				):
					if si_name and si_name not in self._sales_invoices:
						self._sales_invoices.append(si_name)

				for (ci_name,) in frappe.db.sql(
					"""
					SELECT DISTINCT `consolidated_invoice`
					FROM `tabPOS Invoice`
					WHERE `name` IN %s
						AND `consolidated_invoice` IS NOT NULL
						AND `consolidated_invoice` != ''
					""",
					(pos_invs,),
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

			all_vouchers.extend(
				sorted(
					set(
						self._sales_invoices
						+ self._pos_invoices
						+ self._pos_exchanges
						+ self._stock_entries
						+ self._closings
						+ self._openings
						+ self._merge_logs
					)
				)
			)

			# Discover & delete Repost Item Valuation rows (both Transaction-based AND
			# Item-and-Warehouse-based where voucher_no IS NULL) plus attached Files.
			riv_names: set[str] = set()
			if all_vouchers:
				for (riv_name,) in frappe.db.sql(
					"SELECT `name` FROM `tabRepost Item Valuation` WHERE `voucher_no` IN %s",
					(tuple(all_vouchers),),
				):
					riv_names.add(riv_name)
			if self._items:
				for (riv_name,) in frappe.db.sql(
					"SELECT `name` FROM `tabRepost Item Valuation` WHERE `item_code` IN %s",
					(tuple(self._items),),
				):
					riv_names.add(riv_name)
			if self._warehouses:
				for (riv_name,) in frappe.db.sql(
					"SELECT `name` FROM `tabRepost Item Valuation` WHERE `warehouse` IN %s",
					(tuple(self._warehouses),),
				):
					riv_names.add(riv_name)

			if riv_names:
				riv_tuple = tuple(riv_names)
				frappe.db.sql(
					"""
					DELETE FROM `tabFile`
					WHERE `attached_to_doctype` = 'Repost Item Valuation'
						AND `attached_to_name` IN %s
					""",
					(riv_tuple,),
				)
				frappe.db.sql(
					"""
					DELETE FROM `tabComment`
					WHERE `reference_doctype` = 'Repost Item Valuation'
						AND `reference_name` IN %s
					""",
					(riv_tuple,),
				)
				frappe.db.sql("DELETE FROM `tabRepost Item Valuation` WHERE `name` IN %s", (riv_tuple,))

		def _phase_2_ledgers_and_stock_sync() -> None:
			if all_vouchers:
				v_tuple = tuple(all_vouchers)
				frappe.db.sql("DELETE FROM `tabGL Entry` WHERE `voucher_no` IN %s", (v_tuple,))
				frappe.db.sql("DELETE FROM `tabStock Ledger Entry` WHERE `voucher_no` IN %s", (v_tuple,))
				frappe.db.sql(
					"""
					DELETE FROM `tabPayment Ledger Entry`
					WHERE `voucher_no` IN %s OR `against_voucher_no` IN %s
					""",
					(v_tuple, v_tuple),
				)
			if self._branches:
				frappe.db.sql("DELETE FROM `tabCloud Stock Sync Log` WHERE `branch_id` IN %s", (tuple(self._branches),))
			if self._warehouses:
				frappe.db.sql("DELETE FROM `tabCloud Stock Sync Log` WHERE `warehouse` IN %s", (tuple(self._warehouses),))
			if self._items:
				frappe.db.sql("DELETE FROM `tabCloud Stock Sync Log` WHERE `item_code` IN %s", (tuple(self._items),))

		def _phase_3_transactional_docs_and_bins() -> None:
			# Sales Invoices (children -> parent)
			if self._sales_invoices:
				sis = tuple(self._sales_invoices)
				for child in (
					"tabSales Invoice Item",
					"tabSales Invoice Payment",
					"tabSales Taxes and Charges",
					"tabPayment Schedule",
					"tabPacked Item",
					"tabSales Team",
					"tabSales Invoice Advance",
				):
					frappe.db.sql(f"DELETE FROM `{child}` WHERE `parent` IN %s", (sis,))
				frappe.db.sql("DELETE FROM `tabSales Invoice` WHERE `name` IN %s", (sis,))

			# POS Invoice Merge Logs (children -> parent)
			if self._merge_logs:
				mls = tuple(self._merge_logs)
				frappe.db.sql("DELETE FROM `tabPOS Invoice Reference` WHERE `parent` IN %s", (mls,))
				frappe.db.sql("DELETE FROM `tabPOS Invoice Merge Log` WHERE `name` IN %s", (mls,))

			# POS Closing Entries (children -> parent)
			if self._closings:
				clos = tuple(self._closings)
				for child in ("tabPOS Invoice Reference", "tabPOS Closing Entry Detail", "tabPOS Closing Entry Taxes"):
					frappe.db.sql(f"DELETE FROM `{child}` WHERE `parent` IN %s", (clos,))
				frappe.db.sql("DELETE FROM `tabPOS Closing Entry` WHERE `name` IN %s", (clos,))

			# POS Exchanges (children -> parent)
			if self._pos_exchanges:
				exchs = tuple(self._pos_exchanges)
				for child in ("tabPOS Exchange Item", "tabPOS Exchange Payment"):
					frappe.db.sql(f"DELETE FROM `{child}` WHERE `parent` IN %s", (exchs,))
				frappe.db.sql("DELETE FROM `tabPOS Exchange` WHERE `name` IN %s", (exchs,))

			# POS Invoices (children -> parent)
			if self._pos_invoices:
				invs = tuple(self._pos_invoices)
				for child in (
					"tabPOS Invoice Item",
					"tabSales Invoice Payment",
					"tabSales Taxes and Charges",
					"tabPacked Item",
					"tabPayment Schedule",
				):
					frappe.db.sql(f"DELETE FROM `{child}` WHERE `parent` IN %s", (invs,))
				frappe.db.sql("DELETE FROM `tabPOS Invoice` WHERE `name` IN %s", (invs,))

			# POS Opening Entries (children -> parent)
			if self._openings:
				opes = tuple(self._openings)
				frappe.db.sql("DELETE FROM `tabPOS Opening Entry Detail` WHERE `parent` IN %s", (opes,))
				frappe.db.sql("DELETE FROM `tabPOS Opening Entry` WHERE `name` IN %s", (opes,))

			# Seeding Stock Entries (children -> parent)
			if self._stock_entries:
				ses = tuple(self._stock_entries)
				frappe.db.sql("DELETE FROM `tabStock Entry Detail` WHERE `parent` IN %s", (ses,))
				frappe.db.sql("DELETE FROM `tabStock Entry` WHERE `name` IN %s", (ses,))

			# Bin rows strictly for disposable items & warehouses
			if self._items:
				frappe.db.sql("DELETE FROM `tabBin` WHERE `item_code` IN %s", (tuple(self._items),))
			if self._warehouses:
				frappe.db.sql("DELETE FROM `tabBin` WHERE `warehouse` IN %s", (tuple(self._warehouses),))

		def _phase_4_sync_v2_control_plane() -> None:
			if self._stage2_worker_ids:
				frappe.db.sql(
					"DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` IN %s",
					(tuple(self._stage2_worker_ids),),
				)
			if self._branches:
				brs = tuple(self._branches)
				frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` IN %s", (brs,))
				frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `branch_id` IN %s", (brs,))
			if self._event_ids:
				eids = tuple(self._event_ids)
				frappe.db.sql("DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` IN %s", (eids,))
				frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `event_id` IN %s", (eids,))
				frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s", (eids,))
			if self._branches:
				brs = tuple(self._branches)
				frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `branch_id` IN %s", (brs,))
			for r_dt, r_dn in self._dlq_roots:
				frappe.db.sql(
					"DELETE FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = %s AND `root_docname` = %s",
					(r_dt, r_dn),
				)
			frappe.db.sql("DELETE FROM `jk_sync_dlq_propagation` WHERE `root_docname` LIKE %s", (bounded_tag_dash,))
			if self._anchor_keys:
				frappe.db.sql("DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` IN %s", (tuple(self._anchor_keys),))
			frappe.db.sql("DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` LIKE %s", (bounded_tag_dash,))
			if self._group_keys:
				frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE `group_key` IN %s", (tuple(self._group_keys),))
			if self._branches:
				brs = tuple(self._branches)
				frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE `branch_id` IN %s", (brs,))
				non_stock_keys = tuple(f"S3::NON_STOCK::{b}" for b in brs)
				frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE `group_key` IN %s", (non_stock_keys,))
				frappe.db.sql("DELETE FROM `jk_sync_branch_fairness` WHERE `branch_id` IN %s", (brs,))
				frappe.db.sql("DELETE FROM `jk_sync_branch_cursor` WHERE `branch_id` IN %s", (brs,))

		def _phase_5_bundles_profiles_warehouses_items() -> None:
			# Product Bundles (children -> parent)
			if self._product_bundles:
				pbs = tuple(self._product_bundles)
				frappe.db.sql("DELETE FROM `tabProduct Bundle Item` WHERE `parent` IN %s", (pbs,))
				frappe.db.sql("DELETE FROM `tabProduct Bundle` WHERE `name` IN %s", (pbs,))

			# POS Profiles (children -> parent)
			for pp in self._pos_profiles:
				if frappe.db.exists("POS Profile", pp):
					frappe.db.sql("DELETE FROM `tabPOS Profile User` WHERE `parent` = %s", (pp,))
					frappe.db.sql("DELETE FROM `tabPOS Payment Method` WHERE `parent` = %s", (pp,))
					frappe.db.sql("DELETE FROM `tabPOS Profile` WHERE `name` = %s", (pp,))

			# Disposable Warehouses deleted via Frappe delete_doc(delete_permanently=True) + rebuild_tree
			# so NestedSet (lft/rgt) on pre-existing `All Warehouses - JK` is restored cleanly
			# without generating Deleted Document or Deleted Comment rows.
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

			# Disposable Items (explicitly delete tabUOM Conversion Detail before tabItem)
			for item_code in self._items:
				if frappe.db.exists("Item", item_code):
					frappe.db.sql("DELETE FROM `tabUOM Conversion Detail` WHERE `parent` = %s", (item_code,))
					frappe.db.sql("DELETE FROM `tabItem Default` WHERE `parent` = %s", (item_code,))
					frappe.db.sql("DELETE FROM `tabItem Price` WHERE `item_code` = %s", (item_code,))
					frappe.db.sql("DELETE FROM `tabItem` WHERE `name` = %s", (item_code,))

		def _phase_6_users_branches_and_comments() -> None:
			# Disposable Users deleted via Frappe delete_doc(delete_permanently=True) so
			# tabNotification Settings, tabDefaultValue, tabHas Role, and other User-derived rows
			# are cleaned up without creating Deleted Document or Deleted Comment rows.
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

			# Disposable Cloud Branch Master + __Auth
			for br in self._branches:
				if frappe.db.exists("Cloud Branch Master", br):
					frappe.db.sql("DELETE FROM `tabCloud Branch Master` WHERE `name` = %s", (br,))
				frappe.db.sql("DELETE FROM `__Auth` WHERE `doctype` = 'Cloud Branch Master' AND `name` = %s", (br,))

			# Clean any Frappe auto-comments/versions/deleted-feed entries attached strictly
			# to our disposable documents (exact equality match on reference_name / subject / deleted_name).
			disposable_names = tuple(
				set(
					all_vouchers
					+ self._warehouses
					+ self._pos_profiles
					+ self._items
					+ self._product_bundles
					+ self._users
					+ self._branches
				)
			)
			if disposable_names:
				frappe.db.sql("DELETE FROM `tabComment` WHERE `reference_name` IN %s", (disposable_names,))
				frappe.db.sql("DELETE FROM `tabVersion` WHERE `docname` IN %s", (disposable_names,))
				frappe.db.sql("DELETE FROM `tabDeleted Document` WHERE `deleted_name` IN %s", (disposable_names,))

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

		def _phase_7_restore_protected_company_sales() -> None:
			# On development.localhost, Selling Settings.sales_update_frequency='Each Transaction'
			# mutates tabCompany.total_monthly_sales on Sales Invoice.submit(). Once all disposable
			# Sales Invoices are removed (Phase 3), restore total_monthly_sales to its exact
			# pre-test snapshot.
			orig_monthly_sales = self._baseline_protected.get("company_total_monthly_sales")
			if orig_monthly_sales is not None:
				frappe.db.sql(
					"UPDATE `tabCompany` SET `total_monthly_sales` = %s WHERE `name` = %s",
					(orig_monthly_sales, COMPANY),
				)

		self._run_cleanup_phase("1_discover_and_riv", _phase_1_discover_and_riv, phase_errors=phase_errors, phase_ok=phase_ok)
		self._run_cleanup_phase(
			"2_ledgers_and_stock_sync",
			_phase_2_ledgers_and_stock_sync,
			phase_errors=phase_errors,
			phase_ok=phase_ok,
			requires=("1_discover_and_riv",),
		)
		self._run_cleanup_phase(
			"3_transactional_docs_and_bins",
			_phase_3_transactional_docs_and_bins,
			phase_errors=phase_errors,
			phase_ok=phase_ok,
			requires=("1_discover_and_riv", "2_ledgers_and_stock_sync"),
		)
		self._run_cleanup_phase(
			"4_sync_v2_control_plane",
			_phase_4_sync_v2_control_plane,
			phase_errors=phase_errors,
			phase_ok=phase_ok,
		)
		self._run_cleanup_phase(
			"5_bundles_profiles_warehouses_items",
			_phase_5_bundles_profiles_warehouses_items,
			phase_errors=phase_errors,
			phase_ok=phase_ok,
			requires=("2_ledgers_and_stock_sync", "3_transactional_docs_and_bins"),
		)
		self._run_cleanup_phase(
			"6_users_branches_and_comments",
			_phase_6_users_branches_and_comments,
			phase_errors=phase_errors,
			phase_ok=phase_ok,
		)
		self._run_cleanup_phase(
			"7_restore_protected_company_sales",
			_phase_7_restore_protected_company_sales,
			phase_errors=phase_errors,
			phase_ok=phase_ok,
			requires=("3_transactional_docs_and_bins",),
		)

		return phase_errors

	# ------------------------------------------------------------------
	# Disposable Fixture Builders
	# ------------------------------------------------------------------

	def _register_cloud_branch(self, label: str) -> tuple[str, str]:
		br = f"P23S4_{self.tag}_{label}"
		sec = f"sec_{br}"
		self._branches.append(br)
		self._branch_secrets[br] = sec
		if not frappe.db.exists("Cloud Branch Master", br):
			prev_sync = getattr(frappe.flags, "is_syncing", False)
			frappe.flags.is_syncing = True
			try:
				frappe.get_doc(
					{
						"doctype": "Cloud Branch Master",
						"branch_id": br,
						"api_key": f"key_{br}",
						"api_secret": sec,
					}
				).insert(ignore_permissions=True)
			finally:
				frappe.flags.is_syncing = prev_sync
		return br, sec

	def _create_cashier(
		self,
		label: str,
		branch_id: str,
		*,
		roles: tuple[str, ...] = ("Sales User",),
	) -> str:
		email = f"p23s4_{label}_{self.tag.lower()}@example.com"
		self._users.append(email)
		if not frappe.db.exists("User", email):
			u = frappe.get_doc(
				{
					"doctype": "User",
					"email": email,
					"first_name": "P23S4",
					"last_name": label,
					"enabled": 1,
					"send_welcome_email": 0,
					"branch_id": branch_id,
					"roles": [{"role": r} for r in roles],
				}
			)
			u.flags.ignore_links = True
			u.insert(ignore_permissions=True)
		return email

	def _create_disposable_warehouse(self, suffix: str, *, branch_id: str | None = None) -> str:
		wh_label = f"_Test_S3I_WH_{suffix}_{self.tag}"
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			wh_dict: dict[str, Any] = {
				"doctype": "Warehouse",
				"warehouse_name": wh_label,
				"parent_warehouse": PARENT_WAREHOUSE,
				"company": COMPANY,
				"is_group": 0,
			}
			if branch_id and frappe.db.has_column("Warehouse", "branch_id"):
				wh_dict["branch_id"] = branch_id
			wh = frappe.get_doc(wh_dict)
			wh.insert(ignore_permissions=True)
		finally:
			frappe.flags.is_syncing = prev_sync
		self._warehouses.append(wh.name)
		self._group_keys.append(make_stage3_group_key(wh.name, branch_id or (self._branches[0] if self._branches else "BR")))
		return wh.name

	def _create_disposable_pos_profile(self, suffix: str, warehouse: str) -> str:
		pp_name = f"_Test_S3I_PP_{suffix}_{self.tag}"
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

	def _create_disposable_item(
		self,
		suffix: str,
		*,
		is_stock_item: int = 1,
		valuation_method: str | None = None,
	) -> str:
		item_code = f"_Test_S3I_Item_{suffix}_{self.tag}"
		self._items.append(item_code)
		if not frappe.db.exists("Item", item_code):
			prev_sync = getattr(frappe.flags, "is_syncing", False)
			frappe.flags.is_syncing = True
			try:
				doc_dict: dict[str, Any] = {
					"doctype": "Item",
					"item_code": item_code,
					"item_name": item_code,
					"item_group": "All Item Groups",
					"stock_uom": "Nos",
					"is_stock_item": is_stock_item,
					"is_sales_item": 1,
					"standard_rate": 100.0,
				}
				if valuation_method:
					doc_dict["valuation_method"] = valuation_method
				frappe.get_doc(doc_dict).insert(ignore_permissions=True)
			finally:
				frappe.flags.is_syncing = prev_sync
		return item_code

	def _create_disposable_product_bundle(
		self,
		parent_item_code: str,
		components: list[tuple[str, float]],
	) -> str:
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			pb = frappe.get_doc(
				{
					"doctype": "Product Bundle",
					"new_item_code": parent_item_code,
					"items": [{"item_code": ic, "qty": qty} for ic, qty in components],
				}
			)
			pb.insert(ignore_permissions=True)
		finally:
			frappe.flags.is_syncing = prev_sync
		self._product_bundles.append(pb.name)
		return pb.name

	def _seed_stock_in_warehouse(
		self,
		warehouse: str,
		item_code: str,
		*,
		qty: float = 20.0,
		rate: float = 60.0,
		posting_date: str = "2026-10-15",
		posting_time: str = "08:00:00",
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
					"posting_time": posting_time,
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

	# ------------------------------------------------------------------
	# Stage 1 Event Builders & HTTP/HMAC Sender
	# ------------------------------------------------------------------

	def _new_event_id(self, prefix: str = "S3IE") -> str:
		eid = f"{prefix}-{self.tag}-{uuid.uuid4().hex[:8]}"
		self._event_ids.append(eid)
		return eid

	def _new_stage2_worker(self, label: str) -> str:
		wid = make_stage2_worker_id(f"P23S4-S2-{self.tag}-{label}")
		self._stage2_worker_ids.append(wid)
		return wid

	def _new_stage3_worker(self, label: str) -> str:
		wid = make_stage3_worker_id(f"P23S4-S3-{self.tag}-{label}")
		self._stage3_worker_ids.append(wid)
		return wid

	def _make_opening_event(
		self,
		*,
		branch_id: str,
		seq: int,
		suffix: str,
		pos_profile: str,
		user: str,
		posting_date: str = "2026-10-20",
	) -> dict[str, Any]:
		eid = self._new_event_id("OPE")
		name = f"{branch_id}-OPE-{self.tag}-{suffix}"
		self._openings.append(name)
		self._anchor_keys.append(make_anchor_doc_key("POS Opening Entry", name))
		self._dlq_roots.append(("POS Opening Entry", name))
		doc = {
			"doctype": "POS Opening Entry",
			"name": name,
			"company": COMPANY,
			"pos_profile": pos_profile,
			"user": user,
			"period_start_date": f"{posting_date} 08:00:00",
			"posting_date": posting_date,
			"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0.0}],
		}
		return {
			"event_id": eid,
			"branch_id": branch_id,
			"branch_seq_id": seq,
			"event_type": "POS Opening",
			"owner": user,
			"source_doctype": "POS Opening Entry",
			"source_docname": name,
			"payload": {"doc": doc},
		}

	def _make_invoice_event(
		self,
		*,
		branch_id: str,
		seq: int,
		suffix: str,
		pos_profile: str,
		user: str,
		opening_name: str,
		items: list[dict[str, Any]],
		posting_date: str = "2026-10-20",
		posting_time: str = "10:15:30",
		is_return: int = 0,
		return_against: str | None = None,
		packed_items: list[dict[str, Any]] | None = None,
	) -> dict[str, Any]:
		eid = self._new_event_id("INV")
		name = f"{branch_id}-PSINV-{self.tag}-{suffix}"
		self._pos_invoices.append(name)
		self._anchor_keys.append(make_anchor_doc_key("POS Invoice", name))
		self._dlq_roots.append(("POS Invoice", name))

		total = sum(flt(r.get("qty", 0)) * flt(r.get("rate", 0)) for r in items)
		doc: dict[str, Any] = {
			"doctype": "POS Invoice",
			"name": name,
			"company": COMPANY,
			"customer": CUSTOMER,
			"pos_profile": pos_profile,
			"posting_date": posting_date,
			"posting_time": posting_time,
			"set_posting_time": 1,
			"is_pos": 1,
			"is_return": is_return,
			"update_stock": 1,
			"currency": frappe.get_cached_value("Company", COMPANY, "default_currency") or "AFN",
			"custom_pos_opening_entry": opening_name,
			"items": items,
			"payments": [{"mode_of_payment": "Cash", "amount": total}],
			"paid_amount": total,
			"grand_total": total,
		}
		if return_against:
			doc["return_against"] = return_against
		if packed_items is not None:
			doc["packed_items"] = packed_items

		return {
			"event_id": eid,
			"branch_id": branch_id,
			"branch_seq_id": seq,
			"event_type": "POS Invoice",
			"owner": user,
			"source_doctype": "POS Invoice",
			"source_docname": name,
			"payload": {"doc": doc},
		}

	def _make_exchange_event(
		self,
		*,
		branch_id: str,
		seq: int,
		suffix: str,
		pos_profile: str,
		user: str,
		original_invoice: str,
		return_invoice: str,
		replacement_invoice: str,
		return_item_code: str,
		replacement_item_code: str,
		return_amount: float = 100.0,
		replacement_amount: float = 120.0,
	) -> dict[str, Any]:
		eid = self._new_event_id("EXCH")
		name = f"{branch_id}-EXCH-{self.tag}-{suffix}"
		self._pos_exchanges.append(name)
		self._anchor_keys.append(make_anchor_doc_key("POS Exchange", name))
		self._dlq_roots.append(("POS Exchange", name))
		doc = {
			"doctype": "POS Exchange",
			"name": name,
			"idempotency_key": f"IDEMP-{self.tag}-{suffix}",
			"original_invoice": original_invoice,
			"return_invoice": return_invoice,
			"replacement_invoice": replacement_invoice,
			"customer": CUSTOMER,
			"company": COMPANY,
			"pos_profile": pos_profile,
			"status": "Completed",
			"return_total": return_amount,
			"replacement_total": replacement_amount,
			"difference": replacement_amount - return_amount,
			"items": [
				{
					"type": "Return",
					"item_code": return_item_code,
					"qty": 1,
					"rate": return_amount,
					"amount": return_amount,
					"is_return": 1,
				},
				{
					"type": "New Sale",
					"item_code": replacement_item_code,
					"qty": 1,
					"rate": replacement_amount,
					"amount": replacement_amount,
					"is_return": 0,
				},
			],
		}
		return {
			"event_id": eid,
			"branch_id": branch_id,
			"branch_seq_id": seq,
			"event_type": "POS Exchange",
			"owner": user,
			"source_doctype": "POS Exchange",
			"source_docname": name,
			"payload": {"doc": doc},
		}

	def _make_closing_event(
		self,
		*,
		branch_id: str,
		seq: int,
		suffix: str,
		pos_profile: str,
		user: str,
		opening_name: str,
		pos_transactions: list[dict[str, Any]],
		posting_date: str = "2026-10-20",
		posting_time: str = "18:00:00",
	) -> dict[str, Any]:
		eid = self._new_event_id("CLO")
		name = f"{branch_id}-CLO-{self.tag}-{suffix}"
		self._closings.append(name)
		self._anchor_keys.append(make_anchor_doc_key("POS Closing Entry", name))
		self._dlq_roots.append(("POS Closing Entry", name))

		net_total = sum(flt(r.get("grand_total", 0)) for r in pos_transactions)
		doc = {
			"doctype": "POS Closing Entry",
			"name": name,
			"company": COMPANY,
			"pos_profile": pos_profile,
			"user": user,
			"pos_opening_entry": opening_name,
			"period_start_date": f"{posting_date} 08:00:00",
			"period_end_date": f"{posting_date} {posting_time}",
			"posting_date": posting_date,
			"posting_time": posting_time,
			"grand_total": net_total,
			"net_total": net_total,
			"pos_transactions": pos_transactions,
			"payment_reconciliation": [
				{
					"mode_of_payment": "Cash",
					"opening_amount": 0.0,
					"expected_amount": net_total,
					"closing_amount": net_total,
				}
			],
		}
		return {
			"event_id": eid,
			"branch_id": branch_id,
			"branch_seq_id": seq,
			"event_type": "POS Closing",
			"owner": user,
			"source_doctype": "POS Closing Entry",
			"source_docname": name,
			"payload": {"doc": doc},
		}

	def _send_stage1_batch(
		self,
		branch_id: str,
		events: list[dict[str, Any]],
		*,
		gzip_body: bool = False,
	) -> tuple[int, dict[str, Any]]:
		body_obj = {"branch_id": branch_id, "events": events}
		raw = json.dumps(body_obj).encode("utf-8")
		headers: dict[str, str] = {}
		if gzip_body:
			raw = gzip.compress(raw)
			headers["Content-Encoding"] = "gzip"
		ts = str(int(datetime(2026, 12, 4, 12, 0, 0).timestamp()))
		sig = compute_batch_signature(branch_id, ts, raw, self._branch_secrets[branch_id])
		headers["X-Branch-ID"] = branch_id
		headers["X-Timestamp"] = ts
		headers["X-Signature"] = sig

		prev_req = getattr(frappe.local, "request", None)
		prev_resp = getattr(frappe.local, "response", None)
		frappe.local.request = _FakeRequest(headers, raw)
		frappe.local.response = frappe._dict()
		try:
			with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
				resp = receive_sync_batch()
			http_code = int(frappe.local.response.get("http_status_code", 200))
			return http_code, resp
		finally:
			frappe.local.request = prev_req
			frappe.local.response = prev_resp

	def _drain_stage2_for_branch(
		self,
		branch_id: str,
		*,
		label: str,
		now: datetime,
		batch_size: int = 20,
		max_passes: int = 6,
	) -> dict[str, Any]:
		"""Run bounded Stage 2 passes until no ready events remain (draining L9 between levels)."""
		completed = 0
		dead_lettered = 0
		deferred = 0
		events: list[Any] = []
		for idx in range(max_passes):
			res = run_stage2_worker_pass(
				worker_id=self._new_stage2_worker(f"{label}_{idx}"),
				batch_size=batch_size,
				branch_ids=[branch_id],
				now=now,
			)
			completed += res.completed_count
			dead_lettered += res.dead_lettered_count
			deferred += res.deferred_count
			events.extend(res.events)
			if res.claimed_count == 0:
				break
		return {
			"completed_count": completed,
			"dead_lettered_count": dead_lettered,
			"deferred_count": deferred,
			"events": events,
		}

	# ------------------------------------------------------------------
	# Query / Assertion Helpers
	# ------------------------------------------------------------------

	def _fetch_group_row(self, group_key: str) -> dict[str, Any] | None:
		rows = frappe.db.sql(
			"SELECT * FROM `jk_sync_stage3_group` WHERE `group_key` = %s",
			(group_key,),
			as_dict=True,
		)
		return dict(rows[0]) if rows else None

	def _get_bin_qty(self, item_code: str, warehouse: str) -> float:
		val = frappe.db.get_value("Bin", {"item_code": item_code, "warehouse": warehouse}, "actual_qty")
		return flt(val)

	def _assert_balanced_gl_entries(self, sales_invoice_name: str) -> list[dict[str, Any]]:
		rows = frappe.db.sql(
			"""
			SELECT `account`, `debit`, `credit`, `company`, `posting_date`
			FROM `tabGL Entry`
			WHERE `voucher_type` = 'Sales Invoice'
				AND `voucher_no` = %s
				AND `is_cancelled` = 0
			""",
			(sales_invoice_name,),
			as_dict=True,
		)
		self.assertGreater(len(rows), 0, f"Expected non-empty GL Entries for {sales_invoice_name}")
		total_debit = sum(flt(r["debit"]) for r in rows)
		total_credit = sum(flt(r["credit"]) for r in rows)
		self.assertAlmostEqual(total_debit, total_credit, places=4)
		self.assertGreater(total_debit, 0.0)
		return [dict(r) for r in rows]


class TestPhase23Stage3ConsolidationFlows(_Stage3IntegrationTestBase):
	"""Step 4A — Scenarios 1–4: 1:1 multi-invoice, cross-floor return/exchange,
	Product Bundles, and zero reverse Cloud Stock Sync Log verification.
	"""

	# ------------------------------------------------------------------
	# Scenario 1 — Multi-Invoice 1:1 Consolidation (Design #3)
	# ------------------------------------------------------------------
	def test_01_multi_invoice_1to1_consolidation_same_customer_shift_warehouse(self) -> None:
		br, _ = self._register_cloud_branch("S01")
		cashier = self._create_cashier("s01", br)
		wh = self._create_disposable_warehouse("S01", branch_id=br)
		pp = self._create_disposable_pos_profile("S01", wh)
		item = self._create_disposable_item("S01", is_stock_item=1)
		self._seed_stock_in_warehouse(wh, item, qty=20.0, rate=60.0)
		frappe.db.commit()

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S01_O", pos_profile=pp, user=cashier)
		inv_events = [
			self._make_invoice_event(
				branch_id=br,
				seq=2,
				suffix="S01_I1",
				pos_profile=pp,
				user=cashier,
				opening_name=ev_open["source_docname"],
				items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh}],
				posting_time="10:01:00",
			),
			self._make_invoice_event(
				branch_id=br,
				seq=3,
				suffix="S01_I2",
				pos_profile=pp,
				user=cashier,
				opening_name=ev_open["source_docname"],
				items=[{"item_code": item, "qty": 2, "rate": 100.0, "warehouse": wh}],
				posting_time="10:02:00",
			),
			self._make_invoice_event(
				branch_id=br,
				seq=4,
				suffix="S01_I3",
				pos_profile=pp,
				user=cashier,
				opening_name=ev_open["source_docname"],
				items=[{"item_code": item, "qty": 3, "rate": 100.0, "warehouse": wh}],
				posting_time="10:03:00",
			),
		]

		code, resp = self._send_stage1_batch(br, [ev_open, *inv_events])
		self.assertEqual((code, resp["status"]), (200, "OK"))

		t0 = datetime(2026, 10, 20, 11, 0, 0)
		s2_res = self._drain_stage2_for_branch(br, label="S01", now=t0, batch_size=10)
		self.assertEqual(s2_res["completed_count"], 4)

		gkey = make_stage3_group_key(wh, br)
		s3_res = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S01"),
			max_events=10,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 1, 0),
		)
		self.assertEqual((s3_res.claimed_count, s3_res.completed_count), (3, 3))

		frappe.db.rollback()
		si_names: set[str] = set()
		ml_names: set[str] = set()
		for ev in inv_events:
			inbox = frappe.db.get_value(
				"Branch Sync Inbox",
				ev["event_id"],
				["status", "consolidated_sales_invoice"],
				as_dict=True,
			)
			self.assertEqual(inbox.status, "PROCESSED")
			self.assertTrue(inbox.consolidated_sales_invoice)
			si_names.add(inbox.consolidated_sales_invoice)

			pos_ci = frappe.db.get_value("POS Invoice", ev["source_docname"], "consolidated_invoice")
			self.assertEqual(pos_ci, inbox.consolidated_sales_invoice)

			si_vals = frappe.db.get_value(
				"Sales Invoice",
				pos_ci,
				["docstatus", "is_consolidated", "customer"],
				as_dict=True,
			)
			self.assertEqual((int(si_vals.docstatus), int(si_vals.is_consolidated), si_vals.customer), (1, 1, CUSTOMER))
			self._assert_balanced_gl_entries(pos_ci)

			ml_rows = frappe.db.sql(
				"""
				SELECT DISTINCT pir.`parent`
				FROM `tabPOS Invoice Reference` pir
				INNER JOIN `tabPOS Invoice Merge Log` ml ON ml.`name` = pir.`parent`
				WHERE pir.`pos_invoice` = %s
					AND pir.`parenttype` = 'POS Invoice Merge Log'
					AND ml.`docstatus` = 1
				""",
				(ev["source_docname"],),
			)
			self.assertEqual(len(ml_rows), 1)
			ml_name = str(ml_rows[0][0])
			ml_names.add(ml_name)
			ref_count = frappe.db.count(
				"POS Invoice Reference",
				{"parent": ml_name, "parenttype": "POS Invoice Merge Log"},
			)
			self.assertEqual(ref_count, 1, f"Merge Log {ml_name} must be strictly 1:1")

		# 3 distinct Sales Invoices and 3 distinct Merge Logs for the same customer/shift/warehouse
		self.assertEqual(len(si_names), 3)
		self.assertEqual(len(ml_names), 3)
		self.assertAlmostEqual(self._get_bin_qty(item, wh), 14.0, places=4)

		g_row = self._fetch_group_row(gkey)
		self.assertIsNotNone(g_row)
		self.assertEqual(g_row["status"], "IDLE")

	# ------------------------------------------------------------------
	# Scenario 2 — Cross-Floor Return & POS Exchange Replacement (Design #4)
	# ------------------------------------------------------------------
	def test_02_cross_floor_return_and_pos_exchange_replacement_isolation(self) -> None:
		br, _ = self._register_cloud_branch("S02")
		cashier = self._create_cashier("s02", br)
		wh_a = self._create_disposable_warehouse("S02A", branch_id=br)
		wh_b = self._create_disposable_warehouse("S02B", branch_id=br)
		pp_a = self._create_disposable_pos_profile("S02A", wh_a)
		pp_b = self._create_disposable_pos_profile("S02B", wh_b)
		item_a = self._create_disposable_item("S02A", is_stock_item=1)
		item_b = self._create_disposable_item("S02B", is_stock_item=1)
		self._seed_stock_in_warehouse(wh_a, item_a, qty=20.0, rate=50.0)
		self._seed_stock_in_warehouse(wh_b, item_b, qty=20.0, rate=70.0)
		frappe.db.commit()

		ev_open_a = self._make_opening_event(branch_id=br, seq=1, suffix="S02_OA", pos_profile=pp_a, user=cashier)
		ev_open_b = self._make_opening_event(branch_id=br, seq=2, suffix="S02_OB", pos_profile=pp_b, user=cashier)
		ev_orig = self._make_invoice_event(
			branch_id=br,
			seq=3,
			suffix="S02_ORIG",
			pos_profile=pp_a,
			user=cashier,
			opening_name=ev_open_a["source_docname"],
			items=[{"item_code": item_a, "qty": 2, "rate": 100.0, "warehouse": wh_a}],
			posting_time="10:10:00",
		)
		code0, resp0 = self._send_stage1_batch(br, [ev_open_a, ev_open_b, ev_orig])
		self.assertEqual((code0, resp0["status"]), (200, "OK"))

		t0 = datetime(2026, 10, 20, 11, 0, 0)
		s2_orig = self._drain_stage2_for_branch(br, label="S02_ORIG", now=t0, batch_size=10)
		self.assertEqual((s2_orig["completed_count"], s2_orig["dead_lettered_count"]), (3, 0))
		frappe.db.rollback()

		orig_item_row_name = frappe.db.get_value(
			"POS Invoice Item",
			{"parent": ev_orig["source_docname"]},
			"name",
		)
		self.assertTrue(orig_item_row_name)

		# Valid Option 2A cross-floor return: created at Profile B, stock returned to WH_A
		ev_ret = self._make_invoice_event(
			branch_id=br,
			seq=4,
			suffix="S02_RET",
			pos_profile=pp_b,
			user=cashier,
			opening_name=ev_open_b["source_docname"],
			items=[
				{
					"item_code": item_a,
					"qty": -1,
					"rate": 100.0,
					"warehouse": wh_a,
					"pos_invoice_item": orig_item_row_name,
				}
			],
			posting_time="10:20:00",
			is_return=1,
			return_against=ev_orig["source_docname"],
		)
		# Replacement sale at Profile B / WH_B
		ev_repl = self._make_invoice_event(
			branch_id=br,
			seq=5,
			suffix="S02_REPL",
			pos_profile=pp_b,
			user=cashier,
			opening_name=ev_open_b["source_docname"],
			items=[{"item_code": item_b, "qty": 1, "rate": 120.0, "warehouse": wh_b}],
			posting_time="10:20:05",
		)
		ev_exch = self._make_exchange_event(
			branch_id=br,
			seq=6,
			suffix="S02_EXCH",
			pos_profile=pp_b,
			user=cashier,
			original_invoice=ev_orig["source_docname"],
			return_invoice=ev_ret["source_docname"],
			replacement_invoice=ev_repl["source_docname"],
			return_item_code=item_a,
			replacement_item_code=item_b,
			return_amount=100.0,
			replacement_amount=120.0,
		)
		# Invalid cross-floor return attempting to restock into WH_B instead of WH_A
		ev_bad_ret = self._make_invoice_event(
			branch_id=br,
			seq=7,
			suffix="S02_BADRET",
			pos_profile=pp_b,
			user=cashier,
			opening_name=ev_open_b["source_docname"],
			items=[{"item_code": item_a, "qty": -1, "rate": 100.0, "warehouse": wh_b}],
			posting_time="10:25:00",
			is_return=1,
			return_against=ev_orig["source_docname"],
		)

		code, resp = self._send_stage1_batch(
			br,
			[ev_ret, ev_repl, ev_exch, ev_bad_ret],
		)
		self.assertEqual((code, resp["status"]), (200, "OK"))

		s2_res = self._drain_stage2_for_branch(br, label="S02", now=t0, batch_size=20)
		self.assertEqual((s2_res["completed_count"], s2_res["dead_lettered_count"]), (3, 1))

		frappe.db.rollback()
		gkey_a = make_stage3_group_key(wh_a, br)
		gkey_b = make_stage3_group_key(wh_b, br)

		# Verify Stage 2 routing & Option 2A rejection
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_orig["event_id"], "stage3_group_key"), gkey_a)
		ret_inbox = frappe.db.get_value(
			"Branch Sync Inbox",
			ev_ret["event_id"],
			["status", "stage3_group_key", "unmet_stage3_deps"],
			as_dict=True,
		)
		self.assertEqual(ret_inbox.status, "STAGE2_DONE")
		self.assertEqual(ret_inbox.stage3_group_key, gkey_a)
		self.assertEqual(int(ret_inbox.unmet_stage3_deps), 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_repl["event_id"], "stage3_group_key"), gkey_b)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_exch["event_id"], "status"), "PROCESSED")
		bad_ret_inbox = frappe.db.get_value(
			"Branch Sync Inbox",
			ev_bad_ret["event_id"],
			["status", "error_log", "failed_stage"],
			as_dict=True,
		)
		self.assertEqual(bad_ret_inbox.status, "DEAD_LETTER")
		self.assertEqual(bad_ret_inbox.failed_stage, "STAGE2")
		self.assertTrue(bad_ret_inbox.error_log, "Expected detailed error_log on rejected cross-floor return")
		self.assertTrue(
			"MultiWarehouseNotAllowedError" in bad_ret_inbox.error_log
			or "warehouse" in bad_ret_inbox.error_log.lower(),
			f"Expected Option 2A warehouse validation error, got: {bad_ret_inbox.error_log!r}",
		)
		bad_s2_recs = [r for r in s2_res["events"] if r.event_id == ev_bad_ret["event_id"]]
		self.assertEqual(len(bad_s2_recs), 1)
		self.assertEqual(bad_s2_recs[0].outcome, "DEAD_LETTER")
		self.assertFalse(frappe.db.exists("POS Invoice", ev_bad_ret["source_docname"]))

		# 1. Replacement in WH_B consolidates independently before WH_A starts!
		s3_b = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S02B"),
			max_events=5,
			group_keys=[gkey_b],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 1, 0),
		)
		self.assertEqual(s3_b.completed_count, 1)
		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_repl["event_id"], "status"), "PROCESSED")
		self.assertAlmostEqual(self._get_bin_qty(item_b, wh_b), 19.0, places=4)
		# WH_A return is still waiting on original
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_ret["event_id"], "status"), "STAGE2_DONE")

		# 2. Consolidate original in WH_A (max_events=1 -> satisfies L7 PROCESSED + drains L9 recompute)
		s3_a1 = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S02A1"),
			max_events=1,
			group_keys=[gkey_a],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 2, 0),
		)
		self.assertEqual(s3_a1.completed_count, 1)
		frappe.db.rollback()
		orig_si = frappe.db.get_value("POS Invoice", ev_orig["source_docname"], "consolidated_invoice")
		self.assertTrue(orig_si)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_ret["event_id"], "unmet_stage3_deps")), 0)

		# 3. Consolidate cross-floor return in WH_A -> Credit Note linked to orig_si + SLE in WH_A
		s3_a2 = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S02A2"),
			max_events=1,
			group_keys=[gkey_a],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 3, 0),
		)
		self.assertEqual(s3_a2.completed_count, 1)
		frappe.db.rollback()
		ret_si = frappe.db.get_value("POS Invoice", ev_ret["source_docname"], "consolidated_invoice")
		self.assertTrue(ret_si)

		cn = frappe.db.get_value(
			"Sales Invoice",
			ret_si,
			["docstatus", "is_return", "return_against", "posting_date", "posting_time"],
			as_dict=True,
		)
		self.assertEqual((int(cn.docstatus), int(cn.is_return), cn.return_against), (1, 1, orig_si))
		self.assertEqual(str(cn.posting_date), "2026-10-20")
		self.assertEqual(str(cn.posting_time).split(".")[0], "10:20:00")

		cn_item = frappe.db.get_value(
			"Sales Invoice Item",
			{"parent": ret_si},
			["warehouse", "sales_invoice_item", "qty"],
			as_dict=True,
		)
		self.assertEqual(cn_item.warehouse, wh_a)
		self.assertTrue(cn_item.sales_invoice_item, "Credit Note item must link to original Sales Invoice Item")
		self.assertAlmostEqual(flt(cn_item.qty), -1.0, places=4)

		# Net stock: WH_A 20 - 2 + 1 = 19; WH_B 20 - 1 = 19
		self.assertAlmostEqual(self._get_bin_qty(item_a, wh_a), 19.0, places=4)
		self.assertAlmostEqual(self._get_bin_qty(item_b, wh_b), 19.0, places=4)

	# ------------------------------------------------------------------
	# Scenario 3 — Product Bundles: Normal, Return & Rollback (Design #5)
	# ------------------------------------------------------------------
	def test_03_product_bundle_normal_return_and_rollback(self) -> None:
		br, _ = self._register_cloud_branch("S03")
		cashier = self._create_cashier("s03", br)
		wh = self._create_disposable_warehouse("S03", branch_id=br)
		pp = self._create_disposable_pos_profile("S03", wh)

		bundle_parent = self._create_disposable_item("S03_BND", is_stock_item=0)
		comp_a = self._create_disposable_item("S03_CA", is_stock_item=1)
		comp_b = self._create_disposable_item("S03_CB", is_stock_item=1)
		self._create_disposable_product_bundle(bundle_parent, [(comp_a, 2.0), (comp_b, 3.0)])
		self._seed_stock_in_warehouse(wh, comp_a, qty=20.0, rate=30.0)
		self._seed_stock_in_warehouse(wh, comp_b, qty=30.0, rate=40.0)
		frappe.db.commit()

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S03_O", pos_profile=pp, user=cashier)
		ev_sale = self._make_invoice_event(
			branch_id=br,
			seq=2,
			suffix="S03_SALE",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": bundle_parent, "qty": 1, "rate": 250.0, "warehouse": wh}],
			packed_items=[
				{"parent_item": bundle_parent, "item_code": comp_a, "qty": 2.0, "warehouse": wh},
				{"parent_item": bundle_parent, "item_code": comp_b, "qty": 3.0, "warehouse": wh},
			],
			posting_time="10:10:00",
		)
		ev_ret = self._make_invoice_event(
			branch_id=br,
			seq=3,
			suffix="S03_RET",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": bundle_parent, "qty": -1, "rate": 250.0, "warehouse": wh}],
			packed_items=[
				{"parent_item": bundle_parent, "item_code": comp_a, "qty": -2.0, "warehouse": wh},
				{"parent_item": bundle_parent, "item_code": comp_b, "qty": -3.0, "warehouse": wh},
			],
			posting_time="10:20:00",
			is_return=1,
			return_against=ev_sale["source_docname"],
		)

		code, resp = self._send_stage1_batch(br, [ev_open, ev_sale, ev_ret])
		self.assertEqual((code, resp["status"]), (200, "OK"))

		s2_res = self._drain_stage2_for_branch(
			br,
			label="S03A",
			now=datetime(2026, 10, 20, 11, 0, 0),
			batch_size=10,
		)
		self.assertEqual(s2_res["completed_count"], 3)

		gkey = make_stage3_group_key(wh, br)
		# Sub-case A: Normal Product Bundle consolidation
		s3_sale = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S03A"),
			max_events=1,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 1, 0),
		)
		self.assertEqual(s3_sale.completed_count, 1)
		frappe.db.rollback()

		sale_si = frappe.db.get_value("POS Invoice", ev_sale["source_docname"], "consolidated_invoice")
		self.assertTrue(sale_si)
		packed_rows = frappe.db.get_all(
			"Packed Item",
			filters={"parent": sale_si, "parenttype": "Sales Invoice"},
			fields=["item_code", "warehouse", "qty"],
			order_by="item_code asc",
		)
		self.assertEqual(len(packed_rows), 2)
		for row in packed_rows:
			self.assertEqual(row.warehouse, wh)
		# Zero SLE for non-stock parent; exact component deductions in WH
		self.assertEqual(
			frappe.db.count("Stock Ledger Entry", {"voucher_no": sale_si, "item_code": bundle_parent}),
			0,
		)
		self.assertAlmostEqual(self._get_bin_qty(comp_a, wh), 18.0, places=4)
		self.assertAlmostEqual(self._get_bin_qty(comp_b, wh), 27.0, places=4)
		self._assert_balanced_gl_entries(sale_si)

		# Sub-case B: Linked Product Bundle return consolidation
		s3_ret = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S03B"),
			max_events=1,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 2, 0),
		)
		self.assertEqual(s3_ret.completed_count, 1)
		frappe.db.rollback()

		ret_si = frappe.db.get_value("POS Invoice", ev_ret["source_docname"], "consolidated_invoice")
		self.assertTrue(ret_si)
		self.assertEqual(frappe.db.get_value("Sales Invoice", ret_si, "return_against"), sale_si)
		self.assertAlmostEqual(self._get_bin_qty(comp_a, wh), 20.0, places=4)
		self.assertAlmostEqual(self._get_bin_qty(comp_b, wh), 30.0, places=4)

		# Sub-case C: Forced failure during Sales Invoice.submit() rolls back 100% atomically
		ev_rb = self._make_invoice_event(
			branch_id=br,
			seq=4,
			suffix="S03_RB",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": bundle_parent, "qty": 1, "rate": 250.0, "warehouse": wh}],
			packed_items=[
				{"parent_item": bundle_parent, "item_code": comp_a, "qty": 2.0, "warehouse": wh},
				{"parent_item": bundle_parent, "item_code": comp_b, "qty": 3.0, "warehouse": wh},
			],
			posting_time="10:30:00",
		)
		code2, resp2 = self._send_stage1_batch(br, [ev_rb])
		self.assertEqual((code2, resp2["status"]), (200, "OK"))
		s2_rb = run_stage2_worker_pass(
			worker_id=self._new_stage2_worker("S03RB"),
			batch_size=5,
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 3, 0),
		)
		self.assertEqual(s2_rb.completed_count, 1)

		si_count_before = frappe.db.count("Sales Invoice")
		ml_count_before = frappe.db.count("POS Invoice Merge Log")
		ref_count_before = frappe.db.count("POS Invoice Reference")
		gle_count_before = frappe.db.count("GL Entry")
		sle_count_before = frappe.db.count("Stock Ledger Entry")
		ple_count_before = frappe.db.count("Payment Ledger Entry")

		with patch(
			"erpnext.accounts.doctype.sales_invoice.sales_invoice.SalesInvoice.submit",
			side_effect=RuntimeError("forced bundle Sales Invoice submit failure"),
		):
			s3_rb = run_stage3_worker_pass(
				worker_id=self._new_stage3_worker("S03RB"),
				max_events=1,
				group_keys=[gkey],
				branch_ids=[br],
				now=datetime(2026, 10, 20, 11, 4, 0),
			)

		self.assertEqual((s3_rb.retried_count, s3_rb.completed_count), (1, 0))
		frappe.db.rollback()
		self.assertEqual(frappe.db.count("Sales Invoice"), si_count_before)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_count_before)
		self.assertEqual(frappe.db.count("POS Invoice Reference"), ref_count_before)
		self.assertEqual(
			frappe.db.count("POS Invoice Reference", {"pos_invoice": ev_rb["source_docname"]}),
			0,
		)
		self.assertEqual(frappe.db.count("GL Entry"), gle_count_before)
		self.assertEqual(frappe.db.count("Stock Ledger Entry"), sle_count_before)
		self.assertEqual(frappe.db.count("Payment Ledger Entry"), ple_count_before)
		self.assertFalse(frappe.db.get_value("POS Invoice", ev_rb["source_docname"], "consolidated_invoice"))
		self.assertAlmostEqual(self._get_bin_qty(comp_a, wh), 20.0, places=4)
		self.assertAlmostEqual(self._get_bin_qty(comp_b, wh), 30.0, places=4)

		rb_inbox = frappe.db.get_value(
			"Branch Sync Inbox",
			ev_rb["event_id"],
			["status", "retry_count", "next_retry_at", "failed_stage"],
			as_dict=True,
		)
		self.assertEqual(rb_inbox.status, "STAGE3_RETRY_WAIT")
		self.assertEqual(int(rb_inbox.retry_count), 1)
		self.assertIsNotNone(rb_inbox.next_retry_at)
		self.assertEqual(rb_inbox.failed_stage, "STAGE3")

		g_after_rb = self._fetch_group_row(gkey)
		self.assertIsNotNone(g_after_rb)
		self.assertEqual(g_after_rb["status"], "IDLE")

		anchor_rows = frappe.db.sql(
			"SELECT `stage2_done`, `processed` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
			(make_anchor_doc_key("POS Invoice", ev_rb["source_docname"]),),
			as_dict=True,
		)
		self.assertEqual(len(anchor_rows), 1)
		self.assertEqual((int(anchor_rows[0]["stage2_done"]), int(anchor_rows[0]["processed"])), (1, 0))

	# ------------------------------------------------------------------
	# Scenario 4 — Accounting, Stock Ledger & Zero Reverse Cloud Stock Sync (Design #7)
	# ------------------------------------------------------------------
	def test_04_accounting_stock_ledger_and_zero_reverse_cloud_stock_sync(self) -> None:
		br, _ = self._register_cloud_branch("S04")
		cashier = self._create_cashier("s04", br)
		# Populate Warehouse.branch_id so stock.py:log_stock_ledger_entry() is armed!
		wh = self._create_disposable_warehouse("S04", branch_id=br)
		pp = self._create_disposable_pos_profile("S04", wh)
		item = self._create_disposable_item("S04", is_stock_item=1)
		self._seed_stock_in_warehouse(wh, item, qty=10.0, rate=60.0)
		frappe.db.commit()

		# Verify the disposable warehouse genuinely carries branch_id (non-vacuous test)
		if frappe.db.has_column("Warehouse", "branch_id"):
			self.assertEqual(frappe.db.get_value("Warehouse", wh, "branch_id"), br)

		sync_logs_before = frappe.db.count("Cloud Stock Sync Log")

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S04_O", pos_profile=pp, user=cashier)
		ev_inv = self._make_invoice_event(
			branch_id=br,
			seq=2,
			suffix="S04_I",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 2, "rate": 150.0, "warehouse": wh}],
			posting_time="10:15:00",
		)
		code, resp = self._send_stage1_batch(br, [ev_open, ev_inv])
		self.assertEqual((code, resp["status"]), (200, "OK"))

		s2_res = self._drain_stage2_for_branch(
			br,
			label="S04",
			now=datetime(2026, 10, 20, 11, 0, 0),
			batch_size=5,
		)
		self.assertEqual(s2_res["completed_count"], 2)

		gkey = make_stage3_group_key(wh, br)
		s3_res = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S04"),
			max_events=5,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 1, 0),
		)
		self.assertEqual(s3_res.completed_count, 1)
		frappe.db.rollback()

		si_name = frappe.db.get_value("POS Invoice", ev_inv["source_docname"], "consolidated_invoice")
		self.assertTrue(si_name)
		si_flags = frappe.db.get_value("Sales Invoice", si_name, ["is_consolidated", "is_pos"], as_dict=True)
		self.assertEqual(int(si_flags.is_consolidated or 0), 1)
		self.assertEqual(int(si_flags.is_pos or 0), 1)

		# Zero spurious Cloud Stock Sync Log rows created
		self.assertEqual(frappe.db.count("Cloud Stock Sync Log"), sync_logs_before)
		self.assertEqual(frappe.db.count("Cloud Stock Sync Log", {"reference_name": si_name}), 0)

		# Balanced GL Entries, exact SLE, Bin delta, and Payment Ledger Entries
		self._assert_balanced_gl_entries(si_name)
		sle_rows = frappe.db.get_all(
			"Stock Ledger Entry",
			filters={"voucher_type": "Sales Invoice", "voucher_no": si_name, "is_cancelled": 0},
			fields=["item_code", "warehouse", "actual_qty"],
		)
		self.assertEqual(len(sle_rows), 1)
		self.assertEqual((sle_rows[0].item_code, sle_rows[0].warehouse), (item, wh))
		self.assertAlmostEqual(flt(sle_rows[0].actual_qty), -2.0, places=4)
		self.assertAlmostEqual(self._get_bin_qty(item, wh), 8.0, places=4)

		ple_count = frappe.db.count(
			"Payment Ledger Entry",
			{"voucher_type": "Sales Invoice", "voucher_no": si_name, "delinked": 0},
		)
		self.assertGreater(ple_count, 0)


class TestPhase23Stage3BackdatedAndE2E(_Stage3IntegrationTestBase):
	"""Step 4B — Scenarios 5 & 6: Backdated FIFO POS Invoice + isolated Repost Item Valuation
	replay, and full Stage 1 -> Stage 2 -> Stage 3 -> Stage 2 POS Closing Entry E2E workflow.
	"""

	# ------------------------------------------------------------------
	# Scenario 5 — Backdated Invoice & Repost Item Valuation Replay (Design #8)
	# ------------------------------------------------------------------
	def test_05_backdated_invoice_repost_item_valuation_fifo_convergence(self) -> None:
		from erpnext.stock.doctype.repost_item_valuation.repost_item_valuation import repost as execute_single_riv

		br, _ = self._register_cloud_branch("S05")
		cashier = self._create_cashier("s05", br)
		wh = self._create_disposable_warehouse("S05", branch_id=br)
		pp = self._create_disposable_pos_profile("S05", wh)
		item = self._create_disposable_item("S05_FIFO", is_stock_item=1, valuation_method="FIFO")

		# Seed two FIFO layers on 2026-10-20: 5 @ 100.0 (08:00), then 5 @ 200.0 (08:30)
		self._seed_stock_in_warehouse(wh, item, qty=5.0, rate=100.0, posting_date="2026-10-20", posting_time="08:00:00")
		self._seed_stock_in_warehouse(wh, item, qty=5.0, rate=200.0, posting_date="2026-10-20", posting_time="08:30:00")
		frappe.db.commit()

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S05_O", pos_profile=pp, user=cashier)
		ev_1000 = self._make_invoice_event(
			branch_id=br,
			seq=2,
			suffix="S05_1000",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 3, "rate": 300.0, "warehouse": wh}],
			posting_date="2026-10-20",
			posting_time="10:00:00",
		)
		ev_1100 = self._make_invoice_event(
			branch_id=br,
			seq=3,
			suffix="S05_1100",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 3, "rate": 300.0, "warehouse": wh}],
			posting_date="2026-10-20",
			posting_time="11:00:00",
		)

		code1, resp1 = self._send_stage1_batch(br, [ev_open, ev_1000, ev_1100])
		self.assertEqual((code1, resp1["status"]), (200, "OK"))
		s2_1 = self._drain_stage2_for_branch(br, label="S05_1", now=datetime(2026, 10, 20, 12, 0, 0), batch_size=10)
		self.assertEqual(s2_1["completed_count"], 3)

		gkey = make_stage3_group_key(wh, br)
		s3_1 = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S05_1"),
			max_events=10,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 12, 1, 0),
		)
		self.assertEqual(s3_1.completed_count, 2)
		frappe.db.rollback()

		si_1000 = frappe.db.get_value("POS Invoice", ev_1000["source_docname"], "consolidated_invoice")
		si_1100 = frappe.db.get_value("POS Invoice", ev_1100["source_docname"], "consolidated_invoice")
		self.assertTrue(si_1000 and si_1100)

		# Pre-backdate FIFO SLE verification:
		# 10:00 takes 3 @ 100 = -300 (qty_after=7); 11:00 takes 2@100 + 1@200 = -400 (qty_after=4)
		sle_1000_before = frappe.db.get_value(
			"Stock Ledger Entry",
			{"voucher_no": si_1000, "is_cancelled": 0},
			["qty_after_transaction", "stock_value_difference"],
			as_dict=True,
		)
		sle_1100_before = frappe.db.get_value(
			"Stock Ledger Entry",
			{"voucher_no": si_1100, "is_cancelled": 0},
			["qty_after_transaction", "stock_value_difference"],
			as_dict=True,
		)
		self.assertAlmostEqual(flt(sle_1000_before.qty_after_transaction), 7.0, places=4)
		self.assertAlmostEqual(flt(sle_1000_before.stock_value_difference), -300.0, places=4)
		self.assertAlmostEqual(flt(sle_1100_before.qty_after_transaction), 4.0, places=4)
		self.assertAlmostEqual(flt(sle_1100_before.stock_value_difference), -400.0, places=4)

		# Late-arriving backdated 09:30 invoice: set dont_execute_stock_reposts=True to match
		# production (where in_test=False so RepostItemValuation.on_submit() queues without inner commit).
		ev_0930 = self._make_invoice_event(
			branch_id=br,
			seq=4,
			suffix="S05_0930",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 3, "rate": 300.0, "warehouse": wh}],
			posting_date="2026-10-20",
			posting_time="09:30:00",
		)
		code2, resp2 = self._send_stage1_batch(br, [ev_0930])
		self.assertEqual((code2, resp2["status"]), (200, "OK"))
		s2_2 = self._drain_stage2_for_branch(br, label="S05_2", now=datetime(2026, 10, 20, 12, 2, 0), batch_size=5)
		self.assertEqual(s2_2["completed_count"], 1)

		prev_dont_repost = getattr(frappe.flags, "dont_execute_stock_reposts", False)
		prev_through_riv = getattr(frappe.flags, "through_repost_item_valuation", False)
		prev_max_writes = getattr(frappe.db, "MAX_WRITES_PER_TRANSACTION", 200000)
		frappe.flags.dont_execute_stock_reposts = True
		try:
			s3_2 = run_stage3_worker_pass(
				worker_id=self._new_stage3_worker("S05_2"),
				max_events=5,
				group_keys=[gkey],
				branch_ids=[br],
				now=datetime(2026, 10, 20, 12, 3, 0),
			)
			self.assertEqual((s3_2.completed_count, s3_2.retried_count, s3_2.dead_lettered_count), (1, 0, 0))
			frappe.db.rollback()

			si_0930 = frappe.db.get_value("POS Invoice", ev_0930["source_docname"], "consolidated_invoice")
			self.assertTrue(si_0930)
			self.assertEqual(
				frappe.utils.get_time(frappe.db.get_value("Sales Invoice", si_0930, "posting_time")),
				frappe.utils.get_time("09:30:00"),
			)

			# Verify isolated Queued Repost Item Valuation created ONLY for our disposable (item, wh)
			riv_rows = frappe.db.get_all(
				"Repost Item Valuation",
				filters={"item_code": item, "warehouse": wh, "docstatus": 1},
				fields=["name", "status", "based_on", "posting_date", "posting_time"],
			)
			self.assertGreaterEqual(len(riv_rows), 1, "Expected Queued Repost Item Valuation for backdated 09:30 sale")
			for r in riv_rows:
				self.assertEqual(r.status, "Queued")

			# Execute ONLY our isolated disposable RIV(s) — never global repost_entries()!
			for r in riv_rows:
				riv_doc = frappe.get_doc("Repost Item Valuation", r.name)
				execute_single_riv(riv_doc)
			frappe.db.commit()
		finally:
			frappe.flags.dont_execute_stock_reposts = prev_dont_repost
			frappe.flags.through_repost_item_valuation = prev_through_riv
			frappe.db.MAX_WRITES_PER_TRANSACTION = prev_max_writes

		frappe.db.rollback()
		for r in riv_rows:
			self.assertEqual(frappe.db.get_value("Repost Item Valuation", r.name, "status"), "Completed")

		# Verify final converged FIFO SLEs:
		# 09:30 -> 3@100 = -300 (qty_after=7)
		# 10:00 -> 2@100 + 1@200 = -400 (qty_after=4)
		# 11:00 -> 3@200 = -600 (qty_after=1)
		for voucher_no, exp_qty_after, exp_val_diff in (
			(si_0930, 7.0, -300.0),
			(si_1000, 4.0, -400.0),
			(si_1100, 1.0, -600.0),
		):
			sle = frappe.db.get_value(
				"Stock Ledger Entry",
				{"voucher_no": voucher_no, "is_cancelled": 0},
				["actual_qty", "qty_after_transaction", "stock_value_difference"],
				as_dict=True,
			)
			self.assertAlmostEqual(flt(sle.actual_qty), -3.0, places=4)
			self.assertAlmostEqual(flt(sle.qty_after_transaction), exp_qty_after, places=4)
			self.assertAlmostEqual(flt(sle.stock_value_difference), exp_val_diff, places=4)
			self._assert_balanced_gl_entries(voucher_no)

		bin_vals = frappe.db.get_value(
			"Bin",
			{"item_code": item, "warehouse": wh},
			["actual_qty", "stock_value"],
			as_dict=True,
		)
		self.assertAlmostEqual(flt(bin_vals.actual_qty), 1.0, places=4)
		self.assertAlmostEqual(flt(bin_vals.stock_value), 200.0, places=4)

	# ------------------------------------------------------------------
	# Scenario 6 — Full Stage 1 -> Stage 2 -> Stage 3 -> Stage 2 POS Closing E2E (Design #9)
	# ------------------------------------------------------------------
	def test_06_full_stage1_stage2_stage3_stage2_pos_closing_entry_e2e(self) -> None:
		br, _ = self._register_cloud_branch("S06")
		cashier = self._create_cashier("s06", br)
		wh = self._create_disposable_warehouse("S06", branch_id=br)
		pp = self._create_disposable_pos_profile("S06", wh)
		item = self._create_disposable_item("S06", is_stock_item=1)
		self._seed_stock_in_warehouse(wh, item, qty=25.0, rate=50.0)
		frappe.db.commit()

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S06_O", pos_profile=pp, user=cashier)
		ev_inv1 = self._make_invoice_event(
			branch_id=br,
			seq=2,
			suffix="S06_I1",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 2, "rate": 100.0, "warehouse": wh}],
			posting_time="10:00:00",
		)
		ev_inv2 = self._make_invoice_event(
			branch_id=br,
			seq=3,
			suffix="S06_I2",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 1, "rate": 120.0, "warehouse": wh}],
			posting_time="10:05:00",
		)

		# Ingest Opening + 2 sales via gzipped Stage 1 HTTP/HMAC batch
		code1, resp1 = self._send_stage1_batch(br, [ev_open, ev_inv1, ev_inv2], gzip_body=True)
		self.assertEqual((code1, resp1["status"]), (200, "OK"))
		s2_1 = self._drain_stage2_for_branch(br, label="S06_1", now=datetime(2026, 10, 20, 11, 0, 0), batch_size=10)
		self.assertEqual(s2_1["completed_count"], 3)
		frappe.db.rollback()

		inv1_item_row = frappe.db.get_value("POS Invoice Item", {"parent": ev_inv1["source_docname"]}, "name")
		self.assertTrue(inv1_item_row)

		ev_ret1 = self._make_invoice_event(
			branch_id=br,
			seq=4,
			suffix="S06_R1",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[
				{
					"item_code": item,
					"qty": -1,
					"rate": 100.0,
					"warehouse": wh,
					"pos_invoice_item": inv1_item_row,
				}
			],
			posting_time="10:10:00",
			is_return=1,
			return_against=ev_inv1["source_docname"],
		)
		ev_exch = self._make_exchange_event(
			branch_id=br,
			seq=5,
			suffix="S06_EX",
			pos_profile=pp,
			user=cashier,
			original_invoice=ev_inv1["source_docname"],
			return_invoice=ev_ret1["source_docname"],
			replacement_invoice=ev_inv2["source_docname"],
			return_item_code=item,
			replacement_item_code=item,
			return_amount=100.0,
			replacement_amount=120.0,
		)
		ev_close = self._make_closing_event(
			branch_id=br,
			seq=6,
			suffix="S06_CL",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			pos_transactions=[
				{"pos_invoice": ev_inv1["source_docname"], "posting_date": "2026-10-20", "customer": CUSTOMER, "grand_total": 200.0},
				{"pos_invoice": ev_inv2["source_docname"], "posting_date": "2026-10-20", "customer": CUSTOMER, "grand_total": 120.0},
				{"pos_invoice": ev_ret1["source_docname"], "posting_date": "2026-10-20", "customer": CUSTOMER, "grand_total": -100.0},
			],
		)

		code2, resp2 = self._send_stage1_batch(br, [ev_ret1, ev_exch, ev_close], gzip_body=True)
		self.assertEqual((code2, resp2["status"]), (200, "OK"))

		# Stage 2 processes Return + Exchange, while Closing remains blocked on 3 unconsolidated invoices
		s2_2 = self._drain_stage2_for_branch(br, label="S06_2", now=datetime(2026, 10, 20, 11, 5, 0), batch_size=10)
		self.assertEqual(s2_2["completed_count"], 2)
		frappe.db.rollback()

		close_inbox_pre = frappe.db.get_value(
			"Branch Sync Inbox",
			ev_close["event_id"],
			["status", "unmet_stage2_deps"],
			as_dict=True,
		)
		self.assertEqual(close_inbox_pre.status, "RECEIVED")
		self.assertGreater(int(close_inbox_pre.unmet_stage2_deps), 0)
		self.assertFalse(frappe.db.exists("POS Closing Entry", ev_close["source_docname"]))

		# Stage 3 consolidates first 2 invoices (inv1, inv2) -> Closing STILL blocked on ret1!
		gkey = make_stage3_group_key(wh, br)
		s3_partial = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S06_P1"),
			max_events=2,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 10, 0),
		)
		self.assertEqual(s3_partial.completed_count, 2)
		frappe.db.rollback()
		self.assertGreater(
			int(frappe.db.get_value("Branch Sync Inbox", ev_close["event_id"], "unmet_stage2_deps")),
			0,
		)

		# Stage 3 consolidates 3rd invoice (ret1) + drains L9 -> Closing unblocked (unmet_stage2_deps == 0)!
		s3_final = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S06_P2"),
			max_events=5,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 11, 0),
		)
		self.assertEqual(s3_final.completed_count, 1)
		frappe.db.rollback()
		self.assertEqual(
			int(frappe.db.get_value("Branch Sync Inbox", ev_close["event_id"], "unmet_stage2_deps")),
			0,
		)

		si_count_before_close = frappe.db.count("Sales Invoice")
		ml_count_before_close = frappe.db.count("POS Invoice Merge Log")

		# Stage 2 now submits POS Closing Entry cleanly with ZERO duplicate consolidation!
		s2_close = self._drain_stage2_for_branch(br, label="S06_CL", now=datetime(2026, 10, 20, 11, 12, 0), batch_size=5)
		self.assertEqual(s2_close["completed_count"], 1)
		frappe.db.rollback()

		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_close["event_id"], "status"), "PROCESSED")
		self.assertEqual(frappe.db.get_value("POS Closing Entry", ev_close["source_docname"], "docstatus"), 1)
		self.assertEqual(frappe.db.get_value("POS Opening Entry", ev_open["source_docname"], "status"), "Closed")
		self.assertEqual(frappe.db.count("Sales Invoice"), si_count_before_close)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_count_before_close)

		# Verify exact 1:1 consolidated invoices, balanced GLEs, net stock (25 - 2 - 1 + 1 = 23), IDLE lane
		for ev in (ev_inv1, ev_inv2, ev_ret1):
			ci = frappe.db.get_value("POS Invoice", ev["source_docname"], "consolidated_invoice")
			self.assertTrue(ci)
			self._assert_balanced_gl_entries(ci)
		self.assertAlmostEqual(self._get_bin_qty(item, wh), 23.0, places=4)
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

		# Idempotency: re-sending the same Stage 1 batch produces 0 new rows and 0 duplicate invoices
		code_dup, resp_dup = self._send_stage1_batch(br, [ev_ret1, ev_exch, ev_close], gzip_body=True)
		self.assertEqual((code_dup, resp_dup["status"]), (200, "OK"))
		self.assertEqual(frappe.db.count("Sales Invoice"), si_count_before_close)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_count_before_close)


class TestPhase23Stage3ReconciliationAndRQ(_Stage3IntegrationTestBase):
	"""Step 4C — Scenarios 7–9: Pre-consolidation & unknown-commit reconciliation (Option 1),
	forced SalesInvoice.submit() failure with stale-owner fencing protection, and real
	isolated Redis/RQ round-trip execution.
	"""

	# ------------------------------------------------------------------
	# Scenario 7 — Pre-Consolidation & Unknown-Commit Reconciliation (Option 1)
	# ------------------------------------------------------------------
	def test_07_pre_consolidation_and_unknown_commit_reconciliation_option1(self) -> None:
		from datetime import timedelta

		from jk_sync.db.tx import FencingLostError
		from jk_sync.sync.consolidation import consolidate_single_pos_invoice_in_tx
		from jk_sync.sync.stage3 import claim_next_stage3_event
		from jk_sync.sync.stage3_processor import reconcile_stage3_unknown_commit

		br, _ = self._register_cloud_branch("S07")
		cashier = self._create_cashier("s07", br)
		wh = self._create_disposable_warehouse("S07", branch_id=br)
		pp = self._create_disposable_pos_profile("S07", wh)
		item = self._create_disposable_item("S07", is_stock_item=1)
		self._seed_stock_in_warehouse(wh, item, qty=30.0, rate=50.0)
		frappe.db.commit()

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S07_O", pos_profile=pp, user=cashier)
		ev_valid_pre = self._make_invoice_event(
			branch_id=br,
			seq=2,
			suffix="S07_PRE",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh}],
			posting_time="10:01:00",
		)
		ev_missing_si = self._make_invoice_event(
			branch_id=br,
			seq=3,
			suffix="S07_MISS",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh}],
			posting_time="10:02:00",
		)
		ev_cancelled_si = self._make_invoice_event(
			branch_id=br,
			seq=4,
			suffix="S07_CANC",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh}],
			posting_time="10:03:00",
		)
		ev_status_only = self._make_invoice_event(
			branch_id=br,
			seq=5,
			suffix="S07_STAT",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh}],
			posting_time="10:04:00",
		)
		ev_unk = self._make_invoice_event(
			branch_id=br,
			seq=6,
			suffix="S07_UNK",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh}],
			posting_time="10:05:00",
		)

		code, resp = self._send_stage1_batch(
			br,
			[ev_open, ev_valid_pre, ev_missing_si, ev_cancelled_si, ev_status_only, ev_unk],
		)
		self.assertEqual((code, resp["status"]), (200, "OK"))
		s2_res = self._drain_stage2_for_branch(br, label="S07", now=datetime(2026, 10, 20, 11, 0, 0), batch_size=20)
		self.assertEqual(s2_res["completed_count"], 6)
		frappe.db.rollback()

		# Part A.1: Pre-consolidate ev_valid_pre cleanly BEFORE Stage 3 runs
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			pre_cons = consolidate_single_pos_invoice_in_tx(
				ev_valid_pre["source_docname"],
				posting_date="2026-10-20",
				posting_time="10:01:00",
				owner=cashier,
				suppress_notifications=True,
				suppress_notify_update=True,
			)
			# Also create a cancelled Sales Invoice fixture for Part A.3
			canc_si = frappe.copy_doc(frappe.get_doc("Sales Invoice", pre_cons.consolidated_invoice))
			canc_si.name = None
			canc_si.docstatus = 0
			canc_si.update_stock = 0
			canc_si.is_consolidated = 0
			canc_si.set("items", [{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh}])
			canc_si.set("payments", [{"mode_of_payment": "Cash", "amount": 100.0}])
			canc_si.flags.ignore_permissions = True
			canc_si.insert(ignore_permissions=True)
			frappe.db.sql("UPDATE `tabSales Invoice` SET `docstatus` = 2 WHERE `name` = %s", (canc_si.name,))
			self._sales_invoices.append(canc_si.name)
		finally:
			frappe.flags.is_syncing = prev_sync

		# Part A.2: Dangling missing consolidated_invoice
		frappe.db.sql(
			"UPDATE `tabPOS Invoice` SET `consolidated_invoice` = %s WHERE `name` = %s",
			(f"ACC-SINV-MISSING-{self.tag}", ev_missing_si["source_docname"]),
		)
		# Part A.3: Dangling cancelled (docstatus=2) consolidated_invoice
		frappe.db.sql(
			"UPDATE `tabPOS Invoice` SET `consolidated_invoice` = %s WHERE `name` = %s",
			(canc_si.name, ev_cancelled_si["source_docname"]),
		)
		# Part A.4: status='Consolidated' with empty consolidated_invoice
		frappe.db.sql(
			"UPDATE `tabPOS Invoice` SET `status` = 'Consolidated', `consolidated_invoice` = '' WHERE `name` = %s",
			(ev_status_only["source_docname"],),
		)
		frappe.db.commit()

		si_count_before = frappe.db.count("Sales Invoice")
		ml_count_before = frappe.db.count("POS Invoice Merge Log")
		gkey = make_stage3_group_key(wh, br)

		# Process the first 4 events (valid pre-consolidated + 3 supported corrupted states)
		s3_a = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S07A"),
			max_events=4,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 5, 0),
		)
		self.assertEqual((s3_a.completed_count, s3_a.dead_lettered_count), (1, 3))
		frappe.db.rollback()

		# Zero duplicate Sales Invoices or Merge Logs created for any of the 4 cases!
		self.assertEqual(frappe.db.count("Sales Invoice"), si_count_before)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_count_before)

		pre_rec = [r for r in s3_a.events if r.event_id == ev_valid_pre["event_id"]][0]
		self.assertEqual((pre_rec.outcome, pre_rec.reconciliation_mode), ("COMPLETED", "ALREADY_CONSOLIDATED"))
		self.assertEqual(
			frappe.db.get_value("Branch Sync Inbox", ev_valid_pre["event_id"], "consolidated_sales_invoice"),
			pre_cons.consolidated_invoice,
		)
		for bad_ev in (ev_missing_si, ev_cancelled_si, ev_status_only):
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", bad_ev["event_id"], "status"), "DEAD_LETTER")
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", bad_ev["event_id"], "failed_stage"), "STAGE3")
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

		# Part B: reconcile_stage3_unknown_commit() — rolled-back, fencing-lost, and committed cases
		t_claim = datetime(2026, 10, 20, 11, 10, 0)
		w_a = self._new_stage3_worker("S07_WA")
		claim_a = claim_next_stage3_event(
			worker_id=w_a,
			group_keys=[gkey],
			branch_ids=[br],
			lease_ttl_seconds=120,
			now=t_claim,
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claim_a)
		self.assertEqual(claim_a.event_id, ev_unk["event_id"])

		# B.1: Rolled back while ownership still valid -> returns None
		rec_rb = reconcile_stage3_unknown_commit(
			claim_a.group_key,
			claim_a.event_id,
			worker_id=claim_a.worker_id,
			claim_token=claim_a.claim_token,
			expected_group_fence_version=claim_a.group_fence_version,
			expected_event_fence_version=claim_a.event_fence_version,
			now=t_claim + timedelta(seconds=5),
		)
		self.assertIsNone(rec_rb)

		# B.2: Stale worker / fencing lost -> raises FencingLostError without disturbing claim_a
		with self.assertRaises(FencingLostError):
			reconcile_stage3_unknown_commit(
				claim_a.group_key,
				claim_a.event_id,
				worker_id=self._new_stage3_worker("S07_STALE"),
				claim_token="stale-token",
				expected_group_fence_version=claim_a.group_fence_version,
				expected_event_fence_version=claim_a.event_fence_version,
				now=t_claim + timedelta(seconds=6),
			)
		self.assertEqual(self._fetch_group_row(gkey)["locked_by"], w_a)

		# B.3: Complete consolidation via normal processor, then reconcile_stage3_unknown_commit()
		# recognizes committed PROCESSED state with zero duplicates!
		from jk_sync.sync.stage3_processor import process_claimed_stage3_event

		proc_res = process_claimed_stage3_event(
			claim_a.group_key,
			claim_a.event_id,
			worker_id=claim_a.worker_id,
			claim_token=claim_a.claim_token,
			expected_group_fence_version=claim_a.group_fence_version,
			expected_event_fence_version=claim_a.event_fence_version,
			now=t_claim + timedelta(seconds=10),
		)
		self.assertEqual(proc_res.outcome, "COMPLETED")
		si_after_commit = frappe.db.count("Sales Invoice")
		ml_after_commit = frappe.db.count("POS Invoice Merge Log")

		rec_committed = reconcile_stage3_unknown_commit(
			claim_a.group_key,
			claim_a.event_id,
			worker_id=claim_a.worker_id,
			claim_token=claim_a.claim_token,
			expected_group_fence_version=claim_a.group_fence_version,
			expected_event_fence_version=claim_a.event_fence_version,
			now=t_claim + timedelta(seconds=12),
		)
		self.assertIsNotNone(rec_committed)
		self.assertEqual(
			(rec_committed.outcome, rec_committed.reconciliation_mode),
			("COMPLETED", "UNKNOWN_COMMIT_RECONCILED"),
		)
		self.assertEqual(rec_committed.consolidated_sales_invoice, proc_res.consolidated_sales_invoice)
		self.assertEqual(frappe.db.count("Sales Invoice"), si_after_commit)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_after_commit)

	# ------------------------------------------------------------------
	# Scenario 8 — Forced SalesInvoice.submit() Failure & Stale-Owner Protection
	# ------------------------------------------------------------------
	def test_08_forced_sales_invoice_submit_failure_and_stale_owner_protection(self) -> None:
		from datetime import timedelta

		from jk_sync.db.tx import FencingLostError
		from jk_sync.sync.stage3 import claim_next_stage3_event
		from jk_sync.sync.stage3_processor import process_claimed_stage3_event

		br, _ = self._register_cloud_branch("S08")
		cashier = self._create_cashier("s08", br)
		wh = self._create_disposable_warehouse("S08", branch_id=br)
		pp = self._create_disposable_pos_profile("S08", wh)
		item = self._create_disposable_item("S08", is_stock_item=1)
		self._seed_stock_in_warehouse(wh, item, qty=15.0, rate=60.0)
		frappe.db.commit()

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S08_O", pos_profile=pp, user=cashier)
		ev_inv = self._make_invoice_event(
			branch_id=br,
			seq=2,
			suffix="S08_I",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 2, "rate": 100.0, "warehouse": wh}],
			posting_time="10:15:00",
		)
		code, resp = self._send_stage1_batch(br, [ev_open, ev_inv])
		self.assertEqual((code, resp["status"]), (200, "OK"))
		s2_res = self._drain_stage2_for_branch(br, label="S08", now=datetime(2026, 10, 20, 11, 0, 0), batch_size=10)
		self.assertEqual(s2_res["completed_count"], 2)
		frappe.db.rollback()

		gkey = make_stage3_group_key(wh, br)
		t0 = datetime(2026, 10, 20, 11, 5, 0)
		si_before = frappe.db.count("Sales Invoice")
		ml_before = frappe.db.count("POS Invoice Merge Log")
		ref_before = frappe.db.count("POS Invoice Reference")
		gle_before = frappe.db.count("GL Entry")
		sle_before = frappe.db.count("Stock Ledger Entry")
		ple_before = frappe.db.count("Payment Ledger Entry")

		with patch(
			"erpnext.accounts.doctype.sales_invoice.sales_invoice.SalesInvoice.submit",
			side_effect=RuntimeError("forced SalesInvoice.submit failure in Step 4C"),
		):
			s3_fail = run_stage3_worker_pass(
				worker_id=self._new_stage3_worker("S08_FAIL"),
				max_events=1,
				group_keys=[gkey],
				branch_ids=[br],
				now=t0,
			)
		self.assertEqual((s3_fail.retried_count, s3_fail.completed_count), (1, 0))
		frappe.db.rollback()

		# Zero partial consolidation or accounting/stock residue
		self.assertEqual(frappe.db.count("Sales Invoice"), si_before)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_before)
		self.assertEqual(frappe.db.count("POS Invoice Reference"), ref_before)
		self.assertEqual(frappe.db.count("GL Entry"), gle_before)
		self.assertEqual(frappe.db.count("Stock Ledger Entry"), sle_before)
		self.assertEqual(frappe.db.count("Payment Ledger Entry"), ple_before)
		self.assertFalse(frappe.db.get_value("POS Invoice", ev_inv["source_docname"], "consolidated_invoice"))
		self.assertAlmostEqual(self._get_bin_qty(item, wh), 15.0, places=4)

		inbox_retry = frappe.db.get_value(
			"Branch Sync Inbox",
			ev_inv["event_id"],
			["status", "retry_count", "next_retry_at", "failed_stage", "fence_version"],
			as_dict=True,
		)
		self.assertEqual(inbox_retry.status, "STAGE3_RETRY_WAIT")
		self.assertEqual(int(inbox_retry.retry_count), 1)
		self.assertEqual(inbox_retry.failed_stage, "STAGE3")
		self.assertIsNotNone(inbox_retry.next_retry_at)
		g_idle = self._fetch_group_row(gkey)
		self.assertEqual(g_idle["status"], "IDLE")

		# Stale ownership protection: after retry window elapses, Worker B claims the event;
		# a stale caller using old fence/token is rejected with FencingLostError while Worker B succeeds.
		t_retry = inbox_retry.next_retry_at + timedelta(seconds=5)
		w_b = self._new_stage3_worker("S08_WB")
		claim_b = claim_next_stage3_event(
			worker_id=w_b,
			group_keys=[gkey],
			branch_ids=[br],
			lease_ttl_seconds=120,
			now=t_retry,
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claim_b)
		self.assertEqual(claim_b.event_id, ev_inv["event_id"])

		with self.assertRaises(FencingLostError):
			process_claimed_stage3_event(
				gkey,
				ev_inv["event_id"],
				worker_id=self._new_stage3_worker("S08_STALE"),
				claim_token="stale-claim-token",
				expected_group_fence_version=int(g_idle["fence_version"]),
				expected_event_fence_version=int(inbox_retry.fence_version),
				now=t_retry + timedelta(seconds=1),
			)

		# Worker B completes consolidation cleanly
		res_b = process_claimed_stage3_event(
			claim_b.group_key,
			claim_b.event_id,
			worker_id=claim_b.worker_id,
			claim_token=claim_b.claim_token,
			expected_group_fence_version=claim_b.group_fence_version,
			expected_event_fence_version=claim_b.event_fence_version,
			now=t_retry + timedelta(seconds=2),
		)
		self.assertEqual(res_b.outcome, "COMPLETED")
		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_inv["event_id"], "status"), "PROCESSED")
		self.assertAlmostEqual(self._get_bin_qty(item, wh), 13.0, places=4)
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

	# ------------------------------------------------------------------
	# Scenario 9 — Real Isolated Redis/RQ Round-Trip (Design #16)
	# ------------------------------------------------------------------
	def test_09_real_isolated_redis_rq_roundtrip_stage3_worker(self) -> None:
		import os
		import subprocess
		import sys

		from frappe.utils.background_jobs import generate_qname, get_redis_conn
		from rq import Queue

		from jk_sync.db.tx import STAGE3_TIMEOUTS
		from jk_sync.sync.stage3_worker import enqueue_stage3_worker_pass, execute_stage3_worker_job

		br, _ = self._register_cloud_branch("S09")
		cashier = self._create_cashier("s09", br)
		wh = self._create_disposable_warehouse("S09", branch_id=br)
		pp = self._create_disposable_pos_profile("S09", wh)
		item = self._create_disposable_item("S09", is_stock_item=1)
		self._seed_stock_in_warehouse(wh, item, qty=10.0, rate=50.0)
		frappe.db.commit()

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S09_O", pos_profile=pp, user=cashier)
		ev_inv = self._make_invoice_event(
			branch_id=br,
			seq=2,
			suffix="S09_I",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 2, "rate": 100.0, "warehouse": wh}],
			posting_time="10:30:00",
		)
		code, resp = self._send_stage1_batch(br, [ev_open, ev_inv])
		self.assertEqual((code, resp["status"]), (200, "OK"))
		s2_res = self._drain_stage2_for_branch(br, label="S09", now=datetime(2026, 10, 20, 11, 0, 0), batch_size=10)
		self.assertEqual(s2_res["completed_count"], 2)
		frappe.db.rollback()

		gkey = make_stage3_group_key(wh, br)

		# Verify feature-flag gate remains strictly enforced by default (is_cloud=0, sync_v2_enabled=0)
		skipped = execute_stage3_worker_job(group_keys=[gkey], branch_ids=[br])
		self.assertTrue(skipped["skipped"])
		self.assertEqual(skipped["reason"], "SYNC_V2_DISABLED_OR_NOT_CLOUD")
		self.assertIsNone(enqueue_stage3_worker_pass(group_keys=[gkey], branch_ids=[br]))

		# Isolated disposable Redis queue — never touches default/production queues or hooks.py
		isolated_q_short = f"jk_sync_s3_test_{self.tag.lower()}"
		isolated_q_full = generate_qname(isolated_q_short)
		worker_id = self._new_stage3_worker("S09_RQ")
		redis_conn = get_redis_conn()
		enqueued_job = None

		try:
			with patch(
				"frappe.utils.background_jobs.get_queues_timeout",
				return_value={"short": 300, "default": 300, "long": 1500, isolated_q_short: STAGE3_TIMEOUTS.rq_job_timeout},
			):
				enqueued_job = enqueue_stage3_worker_pass(
					queue=isolated_q_short,
					timeout=STAGE3_TIMEOUTS.rq_job_timeout,
					enqueue_after_commit=False,
					require_enabled=False,
					worker_id=worker_id,
					max_events=5,
					group_keys=[gkey],
					branch_ids=[br],
				)
			self.assertIsNotNone(enqueued_job)
			self.assertEqual(enqueued_job.get_status(refresh=True), "queued")

			# Execute genuinely via RQ SimpleWorker(burst=True) in an isolated OS subprocess
			sites_path = os.path.abspath(frappe.local.sites_path)
			worker_script = (
				"import os, frappe; "
				"from rq import Queue, SimpleWorker; "
				"from frappe.utils.background_jobs import get_redis_conn; "
				f"os.chdir({sites_path!r}); "
				"frappe.init(site='development.localhost'); "
				"conn = get_redis_conn(); "
				f"q = Queue({isolated_q_full!r}, connection=conn); "
				"SimpleWorker([q], connection=conn).work(burst=True)"
			)
			proc = subprocess.run(
				[sys.executable, "-c", worker_script],
				cwd=sites_path,
				capture_output=True,
				text=True,
				timeout=90,
			)
			self.assertEqual(
				proc.returncode,
				0,
				f"Subprocess RQ worker failed (rc={proc.returncode}): stdout={proc.stdout}\nstderr={proc.stderr}",
			)

			self.assertEqual(enqueued_job.get_status(refresh=True), "finished")
			ret = enqueued_job.return_value() if callable(enqueued_job.return_value) else enqueued_job.return_value
			self.assertIsInstance(ret, dict)
			self.assertFalse(ret["skipped"])
			self.assertEqual((ret["completed_count"], ret["dead_lettered_count"]), (1, 0))
			json.dumps(ret)  # strictly JSON-serializable

			# Verify durable MariaDB consolidation committed by the RQ worker
			frappe.db.rollback()
			inbox = frappe.db.get_value(
				"Branch Sync Inbox",
				ev_inv["event_id"],
				["status", "consolidated_sales_invoice"],
				as_dict=True,
			)
			self.assertEqual(inbox.status, "PROCESSED")
			self.assertTrue(inbox.consolidated_sales_invoice)
			self.assertEqual(
				frappe.db.get_value("POS Invoice", ev_inv["source_docname"], "consolidated_invoice"),
				inbox.consolidated_sales_invoice,
			)
			self._assert_balanced_gl_entries(inbox.consolidated_sales_invoice)
			self.assertAlmostEqual(self._get_bin_qty(item, wh), 8.0, places=4)
			self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")
		finally:
			if enqueued_job is not None:
				try:
					enqueued_job.delete(remove_from_queue=True)
				except Exception:
					pass
			try:
				q = Queue(isolated_q_full, connection=redis_conn)
				q.empty()
				redis_conn.delete(q.key)
				redis_conn.srem("rq:queues", isolated_q_full)
				extra_keys = redis_conn.keys(f"*{isolated_q_short}*")
				if extra_keys:
					redis_conn.delete(*extra_keys)
			except Exception:
				pass

		# Verify zero disposable Redis keys remain
		self.assertEqual(redis_conn.keys(f"*{isolated_q_short}*"), [])


class TestPhase24Scenario7OrphanSIConflict(_Stage3IntegrationTestBase):
	"""Phase 2.4 — Scenario 7: Orphan & duplicate Sales Invoice reference detection
	before Stage 3 consolidation (`tabSales Invoice Item.pos_invoice` audit).
	"""

	def _create_unlinked_sales_invoice_referencing_pos_invoice(
		self,
		*,
		pos_invoice_name: str,
		item_code: str,
		warehouse: str,
		target_docstatus: int,
	) -> str:
		"""Create a disposable Draft (0), Submitted (1), or Cancelled (2) Sales Invoice
		referencing ``pos_invoice_name`` via ``tabSales Invoice Item.pos_invoice`` WITHOUT
		updating ``POS Invoice.consolidated_invoice``.
		"""
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			si = frappe.get_doc(
				{
					"doctype": "Sales Invoice",
					"company": COMPANY,
					"customer": CUSTOMER,
					"set_posting_time": 1,
					"posting_date": "2026-10-20",
					"posting_time": "10:00:00",
					"is_pos": 1,
					"is_consolidated": 0,
					"update_stock": 0,
					"items": [
						{
							"item_code": item_code,
							"qty": 1,
							"rate": 100.0,
							"warehouse": warehouse,
							"pos_invoice": pos_invoice_name,
						}
					],
					"payments": [{"mode_of_payment": "Cash", "amount": 100.0}],
				}
			)
			si.flags.ignore_permissions = True
			si.set_missing_values()
			si.calculate_taxes_and_totals()
			si.insert(ignore_permissions=True)
			if target_docstatus in (1, 2):
				frappe.db.sql(
					"UPDATE `tabSales Invoice` SET `docstatus` = %s WHERE `name` = %s",
					(target_docstatus, si.name),
				)
				frappe.db.sql(
					"UPDATE `tabSales Invoice Item` SET `docstatus` = %s WHERE `parent` = %s",
					(target_docstatus, si.name),
				)
			self._sales_invoices.append(si.name)
			return si.name
		finally:
			frappe.flags.is_syncing = prev_sync

	# ------------------------------------------------------------------
	# Cases 1, 2, 3 & 10 — Orphan Draft, Orphan Submitted, Multiple Active SIs & Rollback
	# ------------------------------------------------------------------
	def test_10_orphan_draft_submitted_and_multiple_active_si_conflicts_rejected_atomically(self) -> None:
		br, _ = self._register_cloud_branch("S10")
		cashier = self._create_cashier("s10", br)
		wh = self._create_disposable_warehouse("S10", branch_id=br)
		pp = self._create_disposable_pos_profile("S10", wh)
		item = self._create_disposable_item("S10", is_stock_item=1)
		self._seed_stock_in_warehouse(wh, item, qty=20.0, rate=50.0)
		frappe.db.commit()

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S10_O", pos_profile=pp, user=cashier)
		ev_draft = self._make_invoice_event(
			branch_id=br,
			seq=2,
			suffix="S10_DRAFT",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh}],
			posting_time="10:01:00",
		)
		ev_sub = self._make_invoice_event(
			branch_id=br,
			seq=3,
			suffix="S10_SUB",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh}],
			posting_time="10:02:00",
		)
		ev_multi = self._make_invoice_event(
			branch_id=br,
			seq=4,
			suffix="S10_MULTI",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh}],
			posting_time="10:03:00",
		)

		code, resp = self._send_stage1_batch(br, [ev_open, ev_draft, ev_sub, ev_multi])
		self.assertEqual((code, resp["status"]), (200, "OK"))
		s2_res = self._drain_stage2_for_branch(br, label="S10", now=datetime(2026, 10, 20, 11, 0, 0), batch_size=10)
		self.assertEqual(s2_res["completed_count"], 4)
		frappe.db.rollback()

		# Case 1: One orphan Draft SI (docstatus=0)
		self._create_unlinked_sales_invoice_referencing_pos_invoice(
			pos_invoice_name=ev_draft["source_docname"],
			item_code=item,
			warehouse=wh,
			target_docstatus=0,
		)
		# Case 2: One orphan Submitted SI (docstatus=1)
		self._create_unlinked_sales_invoice_referencing_pos_invoice(
			pos_invoice_name=ev_sub["source_docname"],
			item_code=item,
			warehouse=wh,
			target_docstatus=1,
		)
		# Case 3: Multiple active SIs (1 Draft + 1 Submitted) referencing the same POS Invoice
		self._create_unlinked_sales_invoice_referencing_pos_invoice(
			pos_invoice_name=ev_multi["source_docname"],
			item_code=item,
			warehouse=wh,
			target_docstatus=0,
		)
		self._create_unlinked_sales_invoice_referencing_pos_invoice(
			pos_invoice_name=ev_multi["source_docname"],
			item_code=item,
			warehouse=wh,
			target_docstatus=1,
		)
		frappe.db.commit()

		# Snapshot exact accounting, stock, and document counts BEFORE Stage 3 runs
		si_before = frappe.db.count("Sales Invoice")
		ml_before = frappe.db.count("POS Invoice Merge Log")
		ref_before = frappe.db.count("POS Invoice Reference")
		gle_before = frappe.db.count("GL Entry")
		sle_before = frappe.db.count("Stock Ledger Entry")
		ple_before = frappe.db.count("Payment Ledger Entry")
		bin_before = frappe.db.get_value("Bin", {"item_code": item, "warehouse": wh}, ["actual_qty", "stock_value"], as_dict=True)

		gkey = make_stage3_group_key(wh, br)
		s3_res = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S10"),
			max_events=10,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 5, 0),
		)
		self.assertEqual((s3_res.claimed_count, s3_res.completed_count, s3_res.dead_lettered_count), (3, 0, 3))
		frappe.db.rollback()

		# Verify exact CONSOLIDATION_CONFLICT classification, L3 DEAD_LETTER, L7 dead_lettered, L10 enqueued
		for ev in (ev_draft, ev_sub, ev_multi):
			rec = [r for r in s3_res.events if r.event_id == ev["event_id"]][0]
			self.assertEqual((rec.outcome, rec.error_code), ("DEAD_LETTER", "CONSOLIDATION_CONFLICT"))
			self.assertTrue(rec.dlq_propagation_enqueued)

			inbox = frappe.db.get_value(
				"Branch Sync Inbox",
				ev["event_id"],
				["status", "failed_stage", "error_log"],
				as_dict=True,
			)
			self.assertEqual((inbox.status, inbox.failed_stage), ("DEAD_LETTER", "STAGE3"))
			self.assertIn("CONSOLIDATION_CONFLICT", inbox.error_log or "")
			self.assertFalse(frappe.db.get_value("POS Invoice", ev["source_docname"], "consolidated_invoice"))

			anchor = frappe.db.sql(
				"SELECT `processed`, `own_dead_letter_event_id` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
				(make_anchor_doc_key("POS Invoice", ev["source_docname"]),),
				as_dict=True,
			)[0]
			self.assertEqual((int(anchor["processed"]), anchor["own_dead_letter_event_id"]), (0, ev["event_id"]))

		# L5 lane released to IDLE & Case 10 zero residue across all accounting/stock/doc tables
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")
		self.assertEqual(frappe.db.count("Sales Invoice"), si_before)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_before)
		self.assertEqual(frappe.db.count("POS Invoice Reference"), ref_before)
		self.assertEqual(frappe.db.count("GL Entry"), gle_before)
		self.assertEqual(frappe.db.count("Stock Ledger Entry"), sle_before)
		self.assertEqual(frappe.db.count("Payment Ledger Entry"), ple_before)
		bin_after = frappe.db.get_value("Bin", {"item_code": item, "warehouse": wh}, ["actual_qty", "stock_value"], as_dict=True)
		self.assertAlmostEqual(flt(bin_after.actual_qty), flt(bin_before.actual_qty), places=4)
		self.assertAlmostEqual(flt(bin_after.stock_value), flt(bin_before.stock_value), places=4)

	# ------------------------------------------------------------------
	# Cases 4 & 5 — Duplicate Active SI Alongside Valid Link vs Multi-Item Idempotency
	# ------------------------------------------------------------------
	def test_11_duplicate_active_si_alongside_valid_link_vs_multi_item_idempotent_consolidation(self) -> None:
		from jk_sync.sync.consolidation import consolidate_single_pos_invoice_in_tx

		br, _ = self._register_cloud_branch("S11")
		cashier = self._create_cashier("s11", br)
		wh = self._create_disposable_warehouse("S11", branch_id=br)
		pp = self._create_disposable_pos_profile("S11", wh)
		item_a = self._create_disposable_item("S11A", is_stock_item=1)
		item_b = self._create_disposable_item("S11B", is_stock_item=1)
		self._seed_stock_in_warehouse(wh, item_a, qty=20.0, rate=50.0)
		self._seed_stock_in_warehouse(wh, item_b, qty=20.0, rate=60.0)
		frappe.db.commit()

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S11_O", pos_profile=pp, user=cashier)
		# Case 5: Multi-item POS Invoice (2 distinct items -> 2 Sales Invoice Item rows in 1 SI)
		ev_multi_item = self._make_invoice_event(
			branch_id=br,
			seq=2,
			suffix="S11_MI",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[
				{"item_code": item_a, "qty": 1, "rate": 100.0, "warehouse": wh},
				{"item_code": item_b, "qty": 2, "rate": 120.0, "warehouse": wh},
			],
			posting_time="10:01:00",
		)
		# Case 4: Valid pre-consolidated POS Invoice that ALSO has a conflicting second active SI
		ev_dup_link = self._make_invoice_event(
			branch_id=br,
			seq=3,
			suffix="S11_DUP",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item_a, "qty": 1, "rate": 100.0, "warehouse": wh}],
			posting_time="10:02:00",
		)

		code, resp = self._send_stage1_batch(br, [ev_open, ev_multi_item, ev_dup_link])
		self.assertEqual((code, resp["status"]), (200, "OK"))
		s2_res = self._drain_stage2_for_branch(br, label="S11", now=datetime(2026, 10, 20, 11, 0, 0), batch_size=10)
		self.assertEqual(s2_res["completed_count"], 3)
		frappe.db.rollback()

		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			mi_cons = consolidate_single_pos_invoice_in_tx(
				ev_multi_item["source_docname"],
				posting_date="2026-10-20",
				posting_time="10:01:00",
				owner=cashier,
				suppress_notifications=True,
				suppress_notify_update=True,
			)
			dup_cons = consolidate_single_pos_invoice_in_tx(
				ev_dup_link["source_docname"],
				posting_date="2026-10-20",
				posting_time="10:02:00",
				owner=cashier,
				suppress_notifications=True,
				suppress_notify_update=True,
			)
		finally:
			frappe.flags.is_syncing = prev_sync

		# Confirm multi-item SI genuinely has 2 child Sales Invoice Item rows for the same POS Invoice
		self.assertEqual(
			frappe.db.count("Sales Invoice Item", {"parent": mi_cons.consolidated_invoice, "pos_invoice": ev_multi_item["source_docname"]}),
			2,
		)
		# Attach a second conflicting active Draft SI to ev_dup_link
		self._create_unlinked_sales_invoice_referencing_pos_invoice(
			pos_invoice_name=ev_dup_link["source_docname"],
			item_code=item_a,
			warehouse=wh,
			target_docstatus=0,
		)
		frappe.db.commit()

		si_before = frappe.db.count("Sales Invoice")
		ml_before = frappe.db.count("POS Invoice Merge Log")
		gle_before = frappe.db.count("GL Entry")
		sle_before = frappe.db.count("Stock Ledger Entry")
		ple_before = frappe.db.count("Payment Ledger Entry")

		gkey = make_stage3_group_key(wh, br)
		s3_res = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S11"),
			max_events=10,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 5, 0),
		)
		self.assertEqual((s3_res.completed_count, s3_res.dead_lettered_count), (1, 1))
		frappe.db.rollback()

		# Case 5: Multi-item valid pre-consolidated invoice reconciles idempotently!
		mi_rec = [r for r in s3_res.events if r.event_id == ev_multi_item["event_id"]][0]
		self.assertEqual((mi_rec.outcome, mi_rec.reconciliation_mode), ("COMPLETED", "ALREADY_CONSOLIDATED"))
		self.assertEqual(mi_rec.consolidated_sales_invoice, mi_cons.consolidated_invoice)

		# Case 4: Valid link + duplicate active SI rejected with CONSOLIDATION_CONFLICT!
		dup_rec = [r for r in s3_res.events if r.event_id == ev_dup_link["event_id"]][0]
		self.assertEqual((dup_rec.outcome, dup_rec.error_code), ("DEAD_LETTER", "CONSOLIDATION_CONFLICT"))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_dup_link["event_id"], "status"), "DEAD_LETTER")
		self.assertTrue(dup_cons.consolidated_invoice)

		# Zero extra SIs, Merge Logs, or ledgers created
		self.assertEqual(frappe.db.count("Sales Invoice"), si_before)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_before)
		self.assertEqual(frappe.db.count("GL Entry"), gle_before)
		self.assertEqual(frappe.db.count("Stock Ledger Entry"), sle_before)
		self.assertEqual(frappe.db.count("Payment Ledger Entry"), ple_before)
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

	# ------------------------------------------------------------------
	# Cases 6 & 7 — Cancelled-Only SI Reference & Linked Return Credit Note
	# ------------------------------------------------------------------
	def test_12_cancelled_only_si_reference_and_linked_return_credit_note_succeed(self) -> None:
		br, _ = self._register_cloud_branch("S12")
		cashier = self._create_cashier("s12", br)
		wh = self._create_disposable_warehouse("S12", branch_id=br)
		pp = self._create_disposable_pos_profile("S12", wh)
		item = self._create_disposable_item("S12", is_stock_item=1)
		self._seed_stock_in_warehouse(wh, item, qty=20.0, rate=50.0)
		frappe.db.commit()

		ev_open = self._make_opening_event(branch_id=br, seq=1, suffix="S12_O", pos_profile=pp, user=cashier)
		ev_orig = self._make_invoice_event(
			branch_id=br,
			seq=2,
			suffix="S12_ORIG",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[{"item_code": item, "qty": 2, "rate": 100.0, "warehouse": wh}],
			posting_time="10:01:00",
		)
		code1, resp1 = self._send_stage1_batch(br, [ev_open, ev_orig])
		self.assertEqual((code1, resp1["status"]), (200, "OK"))
		s2_1 = self._drain_stage2_for_branch(br, label="S12_1", now=datetime(2026, 10, 20, 11, 0, 0), batch_size=10)
		self.assertEqual(s2_1["completed_count"], 2)
		frappe.db.rollback()

		# Case 6: Existing Cancelled (docstatus=2) SI referencing ev_orig with empty consolidated_invoice
		canc_si = self._create_unlinked_sales_invoice_referencing_pos_invoice(
			pos_invoice_name=ev_orig["source_docname"],
			item_code=item,
			warehouse=wh,
			target_docstatus=2,
		)
		orig_item_name = frappe.db.get_value("POS Invoice Item", {"parent": ev_orig["source_docname"]}, "name")
		frappe.db.commit()

		# Case 7: Linked return POS Invoice against ev_orig
		ev_ret = self._make_invoice_event(
			branch_id=br,
			seq=3,
			suffix="S12_RET",
			pos_profile=pp,
			user=cashier,
			opening_name=ev_open["source_docname"],
			items=[
				{
					"item_code": item,
					"qty": -1,
					"rate": 100.0,
					"warehouse": wh,
					"pos_invoice_item": orig_item_name,
				}
			],
			posting_time="10:10:00",
			is_return=1,
			return_against=ev_orig["source_docname"],
		)
		code2, resp2 = self._send_stage1_batch(br, [ev_ret])
		self.assertEqual((code2, resp2["status"]), (200, "OK"))
		s2_2 = self._drain_stage2_for_branch(br, label="S12_2", now=datetime(2026, 10, 20, 11, 1, 0), batch_size=10)
		self.assertEqual(s2_2["completed_count"], 1)
		frappe.db.rollback()

		gkey = make_stage3_group_key(wh, br)
		# Pass 1: ev_orig ignores Cancelled SI and consolidates cleanly 1:1
		s3_1 = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S12_1"),
			max_events=1,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 2, 0),
		)
		self.assertEqual((s3_1.completed_count, s3_1.dead_lettered_count), (1, 0))
		frappe.db.rollback()
		orig_si = frappe.db.get_value("POS Invoice", ev_orig["source_docname"], "consolidated_invoice")
		self.assertTrue(orig_si)
		self.assertNotEqual(orig_si, canc_si)

		# Pass 2: ev_ret consolidates cleanly into a Credit Note (zero false positive from orig_si!)
		s3_2 = run_stage3_worker_pass(
			worker_id=self._new_stage3_worker("S12_2"),
			max_events=1,
			group_keys=[gkey],
			branch_ids=[br],
			now=datetime(2026, 10, 20, 11, 3, 0),
		)
		self.assertEqual((s3_2.completed_count, s3_2.dead_lettered_count), (1, 0))
		frappe.db.rollback()
		ret_si = frappe.db.get_value("POS Invoice", ev_ret["source_docname"], "consolidated_invoice")
		self.assertTrue(ret_si)
		self.assertEqual(frappe.db.get_value("Sales Invoice", ret_si, "return_against"), orig_si)
		self._assert_balanced_gl_entries(orig_si)
		self._assert_balanced_gl_entries(ret_si)
		self.assertAlmostEqual(self._get_bin_qty(item, wh), 19.0, places=4)

	# ------------------------------------------------------------------
	# Cases 8 & 9 — Concurrent Two-Warehouse Stage 3 & Unknown-Commit Reconciliation
	# ------------------------------------------------------------------
	def test_13_concurrent_two_warehouse_stage3_and_unknown_commit_reconciliation_zero_deadlocks(self) -> None:
		import threading
		from datetime import timedelta

		from jk_sync.sync.stage3 import claim_next_stage3_event
		from jk_sync.sync.stage3_processor import process_claimed_stage3_event, reconcile_stage3_unknown_commit

		br, _ = self._register_cloud_branch("S13")
		cashier = self._create_cashier("s13", br)
		wh_a = self._create_disposable_warehouse("S13A", branch_id=br)
		wh_b = self._create_disposable_warehouse("S13B", branch_id=br)
		pp_a = self._create_disposable_pos_profile("S13A", wh_a)
		pp_b = self._create_disposable_pos_profile("S13B", wh_b)
		item = self._create_disposable_item("S13", is_stock_item=1)
		self._seed_stock_in_warehouse(wh_a, item, qty=20.0, rate=50.0)
		self._seed_stock_in_warehouse(wh_b, item, qty=20.0, rate=50.0)
		frappe.db.commit()

		ev_oa = self._make_opening_event(branch_id=br, seq=1, suffix="S13_OA", pos_profile=pp_a, user=cashier)
		ev_ob = self._make_opening_event(branch_id=br, seq=2, suffix="S13_OB", pos_profile=pp_b, user=cashier)
		batch_events = [ev_oa, ev_ob]
		seq = 3
		invs_a = []
		invs_b = []
		for i in range(1, 4):
			ea = self._make_invoice_event(
				branch_id=br,
				seq=seq,
				suffix=f"S13_A{i}",
				pos_profile=pp_a,
				user=cashier,
				opening_name=ev_oa["source_docname"],
				items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh_a}],
				posting_time=f"10:0{i}:00",
			)
			seq += 1
			eb = self._make_invoice_event(
				branch_id=br,
				seq=seq,
				suffix=f"S13_B{i}",
				pos_profile=pp_b,
				user=cashier,
				opening_name=ev_ob["source_docname"],
				items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh_b}],
				posting_time=f"10:0{i}:05",
			)
			seq += 1
			invs_a.append(ea)
			invs_b.append(eb)
			batch_events.extend([ea, eb])

		# Extra event for Case 9 unknown-commit reconciliation
		ev_unk = self._make_invoice_event(
			branch_id=br,
			seq=seq,
			suffix="S13_UNK",
			pos_profile=pp_a,
			user=cashier,
			opening_name=ev_oa["source_docname"],
			items=[{"item_code": item, "qty": 1, "rate": 100.0, "warehouse": wh_a}],
			posting_time="10:50:00",
		)
		batch_events.append(ev_unk)

		code, resp = self._send_stage1_batch(br, batch_events)
		self.assertEqual((code, resp["status"]), (200, "OK"))
		s2_res = self._drain_stage2_for_branch(br, label="S13", now=datetime(2026, 10, 20, 11, 0, 0), batch_size=20)
		self.assertEqual(s2_res["completed_count"], 9)
		frappe.db.commit()

		gkey_a = make_stage3_group_key(wh_a, br)
		gkey_b = make_stage3_group_key(wh_b, br)
		barrier = threading.Barrier(2)
		results: dict[str, Any] = {}
		errors: list[BaseException] = []

		def _worker(name: str, gkey: str, max_ev: int) -> None:
			try:
				frappe.init(site="development.localhost")
				frappe.connect()
				barrier.wait(timeout=15)
				results[name] = run_stage3_worker_pass(
					worker_id=self._new_stage3_worker(name),
					max_events=max_ev,
					group_keys=[gkey],
					branch_ids=[br],
					now=datetime(2026, 10, 20, 11, 5, 0),
				)
			except BaseException as exc:
				errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t_a = threading.Thread(target=_worker, args=("S13_WA", gkey_a, 3))
		t_b = threading.Thread(target=_worker, args=("S13_WB", gkey_b, 3))
		t_a.start()
		t_b.start()
		t_a.join(timeout=60)
		t_b.join(timeout=60)

		self.assertEqual(errors, [], f"Concurrent Stage 3 threads raised errors: {errors}")
		self.assertEqual((results["S13_WA"].completed_count, results["S13_WA"].retried_count, results["S13_WA"].dead_lettered_count), (3, 0, 0))
		self.assertEqual((results["S13_WB"].completed_count, results["S13_WB"].retried_count, results["S13_WB"].dead_lettered_count), (3, 0, 0))

		frappe.db.rollback()
		all_sis = set()
		for ev in invs_a + invs_b:
			ci = frappe.db.get_value("POS Invoice", ev["source_docname"], "consolidated_invoice")
			self.assertTrue(ci)
			all_sis.add(ci)
		self.assertEqual(len(all_sis), 6)
		self.assertAlmostEqual(self._get_bin_qty(item, wh_a), 17.0, places=4)
		self.assertAlmostEqual(self._get_bin_qty(item, wh_b), 17.0, places=4)

		# Case 9: Unknown-commit reconciliation on ev_unk produces 0 duplicate SIs
		t_u = datetime(2026, 10, 20, 11, 10, 0)
		claim_u = claim_next_stage3_event(
			worker_id=self._new_stage3_worker("S13_WU"),
			group_keys=[gkey_a],
			branch_ids=[br],
			lease_ttl_seconds=120,
			now=t_u,
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claim_u)
		self.assertEqual(claim_u.event_id, ev_unk["event_id"])
		proc_u = process_claimed_stage3_event(
			claim_u.group_key,
			claim_u.event_id,
			worker_id=claim_u.worker_id,
			claim_token=claim_u.claim_token,
			expected_group_fence_version=claim_u.group_fence_version,
			expected_event_fence_version=claim_u.event_fence_version,
			now=t_u + timedelta(seconds=2),
		)
		self.assertEqual(proc_u.outcome, "COMPLETED")
		si_count_after = frappe.db.count("Sales Invoice")
		ml_count_after = frappe.db.count("POS Invoice Merge Log")

		rec_u = reconcile_stage3_unknown_commit(
			claim_u.group_key,
			claim_u.event_id,
			worker_id=claim_u.worker_id,
			claim_token=claim_u.claim_token,
			expected_group_fence_version=claim_u.group_fence_version,
			expected_event_fence_version=claim_u.event_fence_version,
			now=t_u + timedelta(seconds=5),
		)
		self.assertIsNotNone(rec_u)
		self.assertEqual((rec_u.outcome, rec_u.reconciliation_mode), ("COMPLETED", "UNKNOWN_COMMIT_RECONCILED"))
		self.assertEqual(rec_u.consolidated_sales_invoice, proc_u.consolidated_sales_invoice)
		self.assertEqual(frappe.db.count("Sales Invoice"), si_count_after)
		self.assertEqual(frappe.db.count("POS Invoice Merge Log"), ml_count_after)
