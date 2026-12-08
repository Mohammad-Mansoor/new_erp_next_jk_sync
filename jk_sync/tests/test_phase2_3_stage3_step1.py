"""Phase 2.3 (Step 1) — Real-MariaDB tests for Stage 3 Dynamic Lane Seeding,
Lane Claiming, Dual L5/L3 Fencing, Stage 3 Dependency Gating, and Lease Recovery.

All tests run on ``development.localhost`` using uniquely named disposable fixtures
(warehouses, POS profiles, users, invoices, Inbox rows, Stage 3 lanes, and dependency
rows) and remove 100% of test records in ``tearDown()``. Feature flags remain
``is_cloud=0`` and ``sync_v2_enabled=0`` throughout.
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
from frappe.tests.utils import FrappeTestCase

from jk_sync.db.schema import EPOCH_TIMESTAMP
from jk_sync.db.tx import (
	STAGE3_TIMEOUTS,
	FencingLostError,
	SyncTransactionBrokenError,
	strict_sync_transaction,
)
from jk_sync.sync.dependencies import (
	drain_dependency_recompute_batch,
	make_anchor_doc_key,
	mark_anchor_dead_letter_in_tx,
	process_dlq_propagation_batch,
	satisfy_anchor_in_tx,
)
from jk_sync.sync.stage2 import (
	claim_next_stage2_batch,
	make_stage2_worker_id,
	release_stage2_worker_lease,
)
from jk_sync.sync.stage2_processor import process_claimed_stage2_event
from jk_sync.sync.stage3 import (
	STAGE3_LANE_TYPE_NON_STOCK,
	STAGE3_LANE_TYPE_WAREHOUSE,
	_fetch_expired_stage3_orphan_page_in_tx,
	claim_next_stage3_event,
	ensure_stage3_group_row,
	evaluate_claimed_stage3_dependencies,
	fenced_update_stage3_claim_in_tx,
	list_claimable_stage3_groups,
	lock_and_verify_stage3_claim_in_tx,
	make_stage3_group_key,
	parse_stage3_group_key,
	recover_expired_stage3_leases,
	recover_missing_stage3_group_lanes,
	register_missing_stage3_dependency_and_defer,
	release_stage3_group_if_still_owned,
)

COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
PARENT_WAREHOUSE = "All Warehouses - JK"
POS_PROFILE_A = "Kabul Cash Register"
WAREHOUSE_A = "Kabul Center - JK"
POS_PROFILE_B = "Karte naw branch"
WAREHOUSE_B = "Karteh Naw - JK"


class TestPhase23Stage3Step1(FrappeTestCase):
	"""Real-MariaDB tests for Phase 2.3 Step 1 primitives on development.localhost."""

	def setUp(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.db.rollback()

		self.tag = uuid.uuid4().hex[:8].upper()
		self.branch_1 = f"BR_S3_1_{self.tag}"
		self.branch_2 = f"BR_S3_2_{self.tag}"
		self.cashier_1 = f"s3_cashier1_{self.tag.lower()}@example.com"
		self.item_stock = f"_Test_S3_Stock_{self.tag}"
		self.item_service = f"_Test_S3_Svc_{self.tag}"

		self._created_branches: list[str] = [self.branch_1, self.branch_2]
		self._created_users: list[str] = []
		self._created_items: list[str] = []
		self._created_warehouses: list[str] = []
		self._created_pos_profiles: list[str] = []
		self._created_openings: list[str] = []
		self._created_invoices: list[str] = []
		self._created_inbox_ids: list[str] = []
		self._created_group_keys: list[str] = []
		self._created_anchor_keys: list[str] = []
		self._created_dlq_roots: list[tuple[str, str]] = []
		self._created_worker_ids: list[str] = []

		# Ensure disposable stock & non-stock items and restricted branch cashier
		self._create_disposable_item(self.item_stock, is_stock_item=1)
		self._create_disposable_item(self.item_service, is_stock_item=0)
		self._create_disposable_user(self.cashier_1, self.branch_1)

		now = frappe.utils.now_datetime()
		for br in (self.branch_1, self.branch_2):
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

		if self._created_worker_ids:
			frappe.db.sql(
				"DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` IN %s",
				(tuple(self._created_worker_ids),),
			)
		if self._created_branches:
			frappe.db.sql(
				"DELETE FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` IN %s",
				(tuple(self._created_branches),),
			)

		if self._created_inbox_ids:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` IN %s",
				(tuple(self._created_inbox_ids),),
			)
			frappe.db.sql(
				"DELETE FROM `jk_sync_dependency` WHERE `event_id` IN %s",
				(tuple(self._created_inbox_ids),),
			)
			frappe.db.sql(
				"DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s",
				(tuple(self._created_inbox_ids),),
			)

		if self._created_dlq_roots:
			for r_dt, r_dn in self._created_dlq_roots:
				frappe.db.sql(
					"DELETE FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = %s AND `root_docname` = %s",
					(r_dt, r_dn),
				)

		if self._created_anchor_keys:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` IN %s",
				(tuple(self._created_anchor_keys),),
			)

		if self._created_group_keys:
			frappe.db.sql(
				"DELETE FROM `jk_sync_stage3_group` WHERE `group_key` IN %s",
				(tuple(self._created_group_keys),),
			)

		if self._created_branches:
			frappe.db.sql(
				"DELETE FROM `jk_sync_stage3_group` WHERE `branch_id` IN %s",
				(tuple(self._created_branches),),
			)
			frappe.db.sql(
				"DELETE FROM `jk_sync_branch_fairness` WHERE `branch_id` IN %s",
				(tuple(self._created_branches),),
			)
			frappe.db.sql(
				"DELETE FROM `jk_sync_branch_cursor` WHERE `branch_id` IN %s",
				(tuple(self._created_branches),),
			)

		if self._created_invoices:
			for child in ("tabPOS Invoice Item", "tabSales Invoice Payment", "tabSales Taxes and Charges", "tabPacked Item"):
				frappe.db.sql(f"DELETE FROM `{child}` WHERE `parent` IN %s", (tuple(self._created_invoices),))
			frappe.db.sql("DELETE FROM `tabPOS Invoice` WHERE `name` IN %s", (tuple(self._created_invoices),))

		if self._created_openings:
			frappe.db.sql(
				"DELETE FROM `tabPOS Opening Entry Detail` WHERE `parent` IN %s",
				(tuple(self._created_openings),),
			)
			frappe.db.sql(
				"DELETE FROM `tabPOS Opening Entry` WHERE `name` IN %s",
				(tuple(self._created_openings),),
			)

		if self._created_pos_profiles:
			for child in ("tabPOS Payment Method", "tabPOS Profile User", "tabPOS Item Group", "tabPOS Customer Group"):
				frappe.db.sql(f"DELETE FROM `{child}` WHERE `parent` IN %s", (tuple(self._created_pos_profiles),))
			frappe.db.sql(
				"DELETE FROM `tabPOS Profile` WHERE `name` IN %s",
				(tuple(self._created_pos_profiles),),
			)

		if self._created_warehouses:
			from frappe.utils.nestedset import rebuild_tree

			frappe.db.sql("DELETE FROM `tabBin` WHERE `warehouse` IN %s", (tuple(self._created_warehouses),))
			prev_sync = getattr(frappe.flags, "is_syncing", False)
			frappe.flags.is_syncing = True
			deleted_any_wh = False
			try:
				for wh in reversed(self._created_warehouses):
					if wh == "All Warehouses - JK":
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

		if self._created_items:
			frappe.db.sql("DELETE FROM `tabBin` WHERE `item_code` IN %s", (tuple(self._created_items),))
			frappe.db.sql("DELETE FROM `tabUOM Conversion Detail` WHERE `parent` IN %s", (tuple(self._created_items),))
			frappe.db.sql("DELETE FROM `tabItem Default` WHERE `parent` IN %s", (tuple(self._created_items),))
			frappe.db.sql("DELETE FROM `tabItem` WHERE `name` IN %s", (tuple(self._created_items),))

		if self._created_users:
			for email in self._created_users:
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
			[f"Warehouse {wh}" for wh in self._created_warehouses]
			+ [f"User {email}" for email in self._created_users]
			+ [f"Notification Settings {email}" for email in self._created_users]
		)
		if deleted_subjects:
			frappe.db.sql(
				"DELETE FROM `tabComment` WHERE `comment_type` = 'Deleted' AND `subject` IN %s",
				(deleted_subjects,),
			)
		deleted_names = tuple(set(self._created_warehouses + self._created_users))
		if deleted_names:
			frappe.db.sql("DELETE FROM `tabDeleted Document` WHERE `deleted_name` IN %s", (deleted_names,))

		frappe.db.commit()

	# ------------------------------------------------------------------
	# Fixture helpers
	# ------------------------------------------------------------------

	def _create_disposable_item(self, item_code: str, *, is_stock_item: int) -> None:
		item_group = frappe.db.get_value("Item Group", {"is_group": 0}, "name") or "All Item Groups"
		doc = frappe.get_doc(
			{
				"doctype": "Item",
				"item_code": item_code,
				"item_name": item_code,
				"item_group": item_group,
				"stock_uom": "Nos",
				"is_stock_item": is_stock_item,
				"valuation_rate": 100.0 if is_stock_item else 0.0,
			}
		)
		doc.insert(ignore_permissions=True)
		self._created_items.append(item_code)

	def _create_disposable_user(self, email: str, branch_id: str) -> None:
		u = frappe.get_doc(
			{
				"doctype": "User",
				"email": email,
				"first_name": "S3",
				"last_name": "Cashier",
				"enabled": 1,
				"send_welcome_email": 0,
				"branch_id": branch_id,
				"roles": [{"role": "Sales User"}],
			}
		)
		u.flags.ignore_links = True
		u.insert(ignore_permissions=True)
		self._created_users.append(email)

	def _create_disposable_warehouse(self, label: str) -> str:
		wh_label = f"_Test_S3_WH_{label}_{self.tag}"
		wh = frappe.get_doc(
			{
				"doctype": "Warehouse",
				"warehouse_name": wh_label,
				"company": COMPANY,
				"parent_warehouse": PARENT_WAREHOUSE,
				"is_group": 0,
			}
		)
		wh.insert(ignore_permissions=True)
		self._created_warehouses.append(wh.name)
		self._created_group_keys.append(make_stage3_group_key(wh.name, self.branch_1))
		return wh.name

	def _create_disposable_pos_profile(self, label: str, warehouse_name: str) -> str:
		base_profile = frappe.get_doc("POS Profile", POS_PROFILE_A)
		prof_name = f"_Test_S3_Prof_{label}_{self.tag}"
		prof = frappe.new_doc("POS Profile")
		prof.name = prof_name
		prof.company = base_profile.company
		prof.warehouse = warehouse_name
		prof.currency = base_profile.currency
		prof.selling_price_list = base_profile.selling_price_list
		prof.write_off_account = base_profile.write_off_account
		prof.write_off_cost_center = base_profile.write_off_cost_center
		prof.income_account = base_profile.income_account
		prof.expense_account = base_profile.expense_account
		prof.cost_center = base_profile.cost_center
		prof.customer = base_profile.customer
		for pm in base_profile.payments:
			prof.append("payments", {"mode_of_payment": pm.mode_of_payment, "default": pm.default})
		prof.insert(ignore_permissions=True)
		self._created_pos_profiles.append(prof.name)
		return prof.name

	def _create_open_pos_opening_entry(self, pos_profile: str, user: str) -> str:
		poe_name = f"{self.branch_1}-POE-{uuid.uuid4().hex[:8].upper()}"
		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			poe = frappe.get_doc(
				{
					"doctype": "POS Opening Entry",
					"company": COMPANY,
					"pos_profile": pos_profile,
					"user": user,
					"period_start_date": frappe.utils.now_datetime(),
					"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0.0}],
				}
			)
			poe.insert(set_name=poe_name, ignore_permissions=True)
			poe.submit()
		finally:
			frappe.flags.is_syncing = prev_sync
		self._created_openings.append(poe.name)
		self._created_anchor_keys.append(f"POS Opening Entry::{poe.name}")
		return poe.name

	def _build_pos_invoice_dict(
		self,
		*,
		pos_profile: str,
		warehouse: str | None,
		item_code: str,
		opening_name: str,
		posting_date: str = "2026-10-20",
		posting_time: str = "10:00:00",
	) -> dict[str, Any]:
		inv_name = f"{self.branch_1}-POS-{uuid.uuid4().hex[:8].upper()}"
		self._created_invoices.append(inv_name)
		self._created_anchor_keys.append(f"POS Invoice::{inv_name}")
		self._created_dlq_roots.append(("POS Invoice", inv_name))
		item_row: dict[str, Any] = {
			"item_code": item_code,
			"qty": 1,
			"rate": 100.0,
		}
		if warehouse:
			item_row["warehouse"] = warehouse
		return {
			"doctype": "POS Invoice",
			"name": inv_name,
			"company": COMPANY,
			"customer": CUSTOMER,
			"pos_profile": pos_profile,
			"is_pos": 1,
			"is_return": 0,
			"set_posting_time": 1,
			"posting_date": posting_date,
			"posting_time": posting_time,
			"custom_pos_opening_entry": opening_name,
			"items": [item_row],
			"payments": [{"mode_of_payment": "Cash", "amount": 100.0}],
		}

	def _insert_inbox_row(
		self,
		*,
		event_id: str | None = None,
		branch_id: str | None = None,
		branch_seq_id: int = 1,
		event_type: str = "POS Invoice",
		status: str = "STAGE2_DONE",
		source_doctype: str = "POS Invoice",
		source_docname: str | None = None,
		owner_user: str | None = None,
		authoritative_warehouse: str | None = None,
		stage3_group_key: str | None = None,
		warehouses_verified: int = 1,
		unmet_stage2_deps: int = 0,
		unmet_stage3_deps: int = 0,
		posting_datetime: datetime | None = None,
		next_retry_at: datetime | None = None,
		payload_dict: dict[str, Any] | None = None,
		fence_version: int = 1,
		retry_count: int = 0,
		locked_by: str | None = None,
		claim_token: str | None = None,
		locked_at: datetime | None = None,
		lease_expires_at: datetime | None = None,
	) -> str:
		eid = event_id or f"EVT-S3-{self.tag}-{uuid.uuid4().hex[:8]}"
		br = branch_id or self.branch_1
		docname = source_docname or f"{br}-POS-{uuid.uuid4().hex[:6]}"
		pdt = posting_datetime or datetime(2026, 10, 20, 10, 0, 0)
		now = frappe.utils.now_datetime()
		payload_json = json.dumps(payload_dict) if payload_dict is not None else json.dumps({"doc": {"doctype": source_doctype, "name": docname}})

		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox` (
				`name`, `event_id`, `branch_id`, `branch_seq_id`, `event_type`, `status`,
				`source_doctype`, `source_docname`, `owner_user`, `stage2_priority`,
				`unmet_stage2_deps`, `unmet_stage3_deps`, `posting_datetime`,
				`authoritative_warehouse`, `stage3_group_key`, `warehouses_verified`,
				`fence_version`, `retry_count`, `next_retry_at`,
				`locked_by`, `claim_token`, `locked_at`, `lease_expires_at`,
				`payload`, `creation`, `modified`, `owner`, `modified_by`, `docstatus`, `idx`
			)
			VALUES (
				%s, %s, %s, %s, %s, %s,
				%s, %s, %s, 20,
				%s, %s, %s,
				%s, %s, %s,
				%s, %s, %s,
				%s, %s, %s, %s,
				%s, %s, %s, 'Administrator', 'Administrator', 0, 0
			)
			""",
			(
				eid, eid, br, branch_seq_id, event_type, status,
				source_doctype, docname, owner_user or self.cashier_1,
				unmet_stage2_deps, unmet_stage3_deps, pdt,
				authoritative_warehouse, stage3_group_key, warehouses_verified,
				fence_version, retry_count, next_retry_at,
				locked_by, claim_token, locked_at, lease_expires_at,
				payload_json, now, now,
			),
		)
		self._created_inbox_ids.append(eid)
		self._created_anchor_keys.append(f"{source_doctype}::{docname}")
		self._created_dlq_roots.append((source_doctype, docname))
		return eid

	def _fetch_group_row(self, group_key: str) -> dict[str, Any] | None:
		rows = frappe.db.sql(
			"SELECT * FROM `jk_sync_stage3_group` WHERE `group_key` = %s",
			(group_key,),
			as_dict=True,
		)
		return dict(rows[0]) if rows else None

	# ------------------------------------------------------------------
	# Step 1A Tests (1-6): Dynamic Stage 3 Lane Seeding (Layer 1 & Layer 2)
	# ------------------------------------------------------------------

	def test_01_normal_warehouse_lane_creation(self) -> None:
		new_wh = self._create_disposable_warehouse("NEW01")
		frappe.db.commit()

		key = make_stage3_group_key(new_wh, self.branch_1)
		self.assertEqual(key, f"S3::WH::{new_wh}")
		self.assertEqual(parse_stage3_group_key(key), (STAGE3_LANE_TYPE_WAREHOUSE, new_wh, None))
		self.assertIsNone(self._fetch_group_row(key))

		created = ensure_stage3_group_row(
			group_key=key,
			authoritative_warehouse=new_wh,
			branch_id=self.branch_1,
			require_existing_warehouse=True,
		)
		self.assertTrue(created)

		row = self._fetch_group_row(key)
		self.assertIsNotNone(row)
		self.assertEqual(row["lane_type"], STAGE3_LANE_TYPE_WAREHOUSE)
		self.assertEqual(row["warehouse"], new_wh)
		self.assertIsNone(row["branch_id"])
		self.assertEqual(row["status"], "IDLE")
		self.assertEqual(int(row["fence_version"]), 0)

	def test_02_normal_non_stock_lane_creation(self) -> None:
		key = make_stage3_group_key(None, self.branch_1)
		self._created_group_keys.append(key)
		self.assertEqual(key, f"S3::NON_STOCK::{self.branch_1}")
		self.assertEqual(parse_stage3_group_key(key), (STAGE3_LANE_TYPE_NON_STOCK, None, self.branch_1))
		self.assertIsNone(self._fetch_group_row(key))

		created = ensure_stage3_group_row(
			group_key=key,
			authoritative_warehouse=None,
			branch_id=self.branch_1,
		)
		self.assertTrue(created)

		row = self._fetch_group_row(key)
		self.assertIsNotNone(row)
		self.assertEqual(row["lane_type"], STAGE3_LANE_TYPE_NON_STOCK)
		self.assertIsNone(row["warehouse"])
		self.assertEqual(row["branch_id"], self.branch_1)
		self.assertEqual(row["status"], "IDLE")
		self.assertEqual(int(row["fence_version"]), 0)

	def test_03_idempotent_repeated_lane_seeding_and_strict_tx_guard(self) -> None:
		new_wh = self._create_disposable_warehouse("IDEMP")
		frappe.db.commit()
		key = make_stage3_group_key(new_wh, self.branch_1)

		# Runtime guard: MUST refuse invocation inside strict_sync_transaction (prevents L3->L5 inversion)
		with self.assertRaises(SyncTransactionBrokenError):
			with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=20):
				ensure_stage3_group_row(group_key=key, authoritative_warehouse=new_wh, branch_id=self.branch_1)
		self.assertIsNone(self._fetch_group_row(key))

		# First insert creates; repeated calls are idempotent no-ops returning False
		self.assertTrue(ensure_stage3_group_row(group_key=key, authoritative_warehouse=new_wh))
		self.assertFalse(ensure_stage3_group_row(group_key=key, authoritative_warehouse=new_wh))
		self.assertFalse(ensure_stage3_group_row(authoritative_warehouse=new_wh, branch_id=self.branch_1))

		count = int(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage3_group` WHERE `group_key` = %s", (key,))[0][0]
		)
		self.assertEqual(count, 1)

	def test_04_stage2_post_phase_b_seeds_new_warehouse_and_non_stock_lanes(self) -> None:
		new_wh = self._create_disposable_warehouse("S2POST")
		new_prof = self._create_disposable_pos_profile("S2POST", new_wh)
		opening_name = self._create_open_pos_opening_entry(new_prof, self.cashier_1)

		wh_key = make_stage3_group_key(new_wh, self.branch_1)
		ns_key = make_stage3_group_key(None, self.branch_1)
		self._created_group_keys.append(ns_key)

		# Confirm neither lane exists prior to Stage 2 processing
		self.assertIsNone(self._fetch_group_row(wh_key))
		self.assertIsNone(self._fetch_group_row(ns_key))

		# 1. Stock POS Invoice targeting brand-new warehouse
		inv_stock = self._build_pos_invoice_dict(
			pos_profile=new_prof,
			warehouse=new_wh,
			item_code=self.item_stock,
			opening_name=opening_name,
		)
		eid_stock = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=101,
			status="RECEIVED",
			source_docname=inv_stock["name"],
			owner_user=self.cashier_1,
			warehouses_verified=0,
			payload_dict={"doc": inv_stock},
		)

		# 2. Service-only POS Invoice targeting NON_STOCK lane
		inv_svc = self._build_pos_invoice_dict(
			pos_profile=new_prof,
			warehouse=None,
			item_code=self.item_service,
			opening_name=opening_name,
		)
		eid_svc = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=102,
			status="RECEIVED",
			source_docname=inv_svc["name"],
			owner_user=self.cashier_1,
			warehouses_verified=0,
			payload_dict={"doc": inv_svc},
		)
		frappe.db.commit()

		wid = f"s2-seed-{self.tag}"
		self._created_worker_ids.append(wid)
		batch = claim_next_stage2_batch(worker_id=wid, batch_size=5, branch_ids=[self.branch_1])
		self.assertIsNotNone(batch)
		self.assertEqual(len(batch.events), 2)

		for ev in batch.events:
			res = process_claimed_stage2_event(
				ev.event_id,
				worker_id=batch.worker_id,
				claim_token=batch.claim_token,
				expected_fence_version=ev.fence_version,
			)
			self.assertEqual(res.outcome, "COMPLETED")
			self.assertEqual(res.new_inbox_status, "STAGE2_DONE")

		# Verify BOTH lanes were automatically seeded post-Phase-B
		wh_lane = self._fetch_group_row(wh_key)
		ns_lane = self._fetch_group_row(ns_key)
		self.assertIsNotNone(wh_lane)
		self.assertEqual(wh_lane["lane_type"], STAGE3_LANE_TYPE_WAREHOUSE)
		self.assertEqual(wh_lane["warehouse"], new_wh)
		self.assertEqual(wh_lane["status"], "IDLE")

		self.assertIsNotNone(ns_lane)
		self.assertEqual(ns_lane["lane_type"], STAGE3_LANE_TYPE_NON_STOCK)
		self.assertEqual(ns_lane["branch_id"], self.branch_1)
		self.assertEqual(ns_lane["status"], "IDLE")

		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_stock, "stage3_group_key"), wh_key)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid_svc, "stage3_group_key"), ns_key)

	def test_05_stage2_crash_before_layer1_seeding_preserves_commit_and_layer2_heals(self) -> None:
		new_wh = self._create_disposable_warehouse("CRASH")
		new_prof = self._create_disposable_pos_profile("CRASH", new_wh)
		opening_name = self._create_open_pos_opening_entry(new_prof, self.cashier_1)

		wh_key = make_stage3_group_key(new_wh, self.branch_1)
		self.assertIsNone(self._fetch_group_row(wh_key))

		inv_dict = self._build_pos_invoice_dict(
			pos_profile=new_prof,
			warehouse=new_wh,
			item_code=self.item_stock,
			opening_name=opening_name,
		)
		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=201,
			status="RECEIVED",
			source_docname=inv_dict["name"],
			owner_user=self.cashier_1,
			warehouses_verified=0,
			payload_dict={"doc": inv_dict},
		)
		frappe.db.commit()

		wid = f"s2-crash-{self.tag}"
		self._created_worker_ids.append(wid)
		batch = claim_next_stage2_batch(worker_id=wid, batch_size=2, branch_ids=[self.branch_1])
		self.assertIsNotNone(batch)
		ev = batch.events[0]

		# Simulate Layer 1 failure/crash right after Phase B commits
		with patch("jk_sync.sync.stage3.ensure_stage3_group_row", side_effect=RuntimeError("simulated post-commit failure")):
			res = process_claimed_stage2_event(
				ev.event_id,
				worker_id=batch.worker_id,
				claim_token=batch.claim_token,
				expected_fence_version=ev.fence_version,
			)

		# Stage 2 commit MUST NOT be undone or misrepresented
		self.assertEqual(res.outcome, "COMPLETED")
		self.assertEqual(res.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(res.stage3_group_key, wh_key)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "STAGE2_DONE")
		self.assertEqual(frappe.db.get_value("POS Invoice", inv_dict["name"], "docstatus"), 1)
		# Lane is indeed absent after simulated crash
		self.assertIsNone(self._fetch_group_row(wh_key))

		# Layer 2 orphan-lane self-healing discovers and creates the missing lane cleanly
		rec = recover_missing_stage3_group_lanes(branch_ids=[self.branch_1])
		self.assertEqual(rec.discovered_count, 1)
		self.assertEqual(rec.created_group_keys, (wh_key,))
		self.assertEqual(rec.skipped_invalid_keys, ())

		healed = self._fetch_group_row(wh_key)
		self.assertIsNotNone(healed)
		self.assertEqual(healed["lane_type"], STAGE3_LANE_TYPE_WAREHOUSE)
		self.assertEqual(healed["warehouse"], new_wh)
		self.assertEqual(healed["status"], "IDLE")

		# Second Layer 2 pass is an idempotent no-op
		rec2 = recover_missing_stage3_group_lanes(branch_ids=[self.branch_1])
		self.assertEqual(rec2.discovered_count, 0)
		self.assertEqual(rec2.created_group_keys, ())

	def test_06_layer2_recovery_handles_non_stock_and_skips_invalid_keys(self) -> None:
		ns_key = make_stage3_group_key(None, self.branch_2)
		self._created_group_keys.append(ns_key)
		bad_key = f"S3::WH::NON_EXISTENT_WH_{self.tag}"

		# Valid orphaned NON_STOCK row
		self._insert_inbox_row(
			branch_id=self.branch_2,
			branch_seq_id=301,
			status="STAGE2_DONE",
			authoritative_warehouse=None,
			stage3_group_key=ns_key,
			warehouses_verified=1,
			unmet_stage3_deps=0,
		)
		# Invalid orphaned warehouse key (non-existent Warehouse) -> must be skipped, not seeded
		self._insert_inbox_row(
			branch_id=self.branch_2,
			branch_seq_id=302,
			status="STAGE2_DONE",
			authoritative_warehouse=f"NON_EXISTENT_WH_{self.tag}",
			stage3_group_key=bad_key,
			warehouses_verified=1,
			unmet_stage3_deps=0,
		)
		frappe.db.commit()

		rec = recover_missing_stage3_group_lanes(branch_ids=[self.branch_2])
		self.assertEqual(rec.discovered_count, 2)
		self.assertEqual(rec.created_group_keys, (ns_key,))
		self.assertEqual(rec.skipped_invalid_keys, (bad_key,))

		self.assertIsNotNone(self._fetch_group_row(ns_key))
		self.assertIsNone(self._fetch_group_row(bad_key))

	# ------------------------------------------------------------------
	# Step 1B Tests (7-11): Lane Claiming, Dual L5/L3 Fencing & Guarded L5 Release
	# ------------------------------------------------------------------

	def test_07_two_concurrent_workers_racing_same_lane_exactly_one_wins(self) -> None:
		wh = self._create_disposable_warehouse("RACE1")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		e1 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 9, 0, 0),
		)
		self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="STAGE2_DONE",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 10, 0, 0),
		)
		frappe.db.commit()

		site = frappe.local.site
		sites_path = frappe.local.sites_path
		barrier = threading.Barrier(2)
		results: list[Any] = []
		errors: list[Exception] = []
		lock = threading.Lock()

		def _worker(label: str) -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				barrier.wait(timeout=10)
				claimed = claim_next_stage3_event(
					worker_id=f"s3-race-{label}-{self.tag}",
					group_keys=[gkey],
					branch_ids=[self.branch_1],
					recover_missing_lanes=False,
				)
				with lock:
					results.append((label, claimed))
			except Exception as exc:
				with lock:
					errors.append(exc)
			finally:
				frappe.destroy()

		t1 = threading.Thread(target=_worker, args=("W1",))
		t2 = threading.Thread(target=_worker, args=("W2",))
		t1.start()
		t2.start()
		t1.join(timeout=20)
		t2.join(timeout=20)

		self.assertEqual(errors, [])
		winners = [c for _lbl, c in results if c is not None]
		losers = [c for _lbl, c in results if c is None]
		self.assertEqual(len(winners), 1, msg="Exactly one worker may own a warehouse lane")
		self.assertEqual(len(losers), 1)

		win = winners[0]
		self.assertEqual(win.group_key, gkey)
		self.assertEqual(win.event_id, e1, msg="Must claim chronological head event")
		self.assertEqual(win.group_fence_version, 1)
		self.assertEqual(win.event_fence_version, 2)

		frappe.db.rollback()
		g_row = self._fetch_group_row(gkey)
		self.assertEqual(g_row["status"], "LOCKED")
		self.assertEqual(g_row["locked_by"], win.worker_id)
		self.assertEqual(g_row["claim_token"], win.claim_token)
		self.assertEqual(g_row["current_event_id"], e1)
		self.assertEqual(int(g_row["fence_version"]), 1)

	def test_08_two_concurrent_workers_claim_different_warehouse_lanes_in_parallel(self) -> None:
		wh_a = self._create_disposable_warehouse("PARA_A")
		wh_b = self._create_disposable_warehouse("PARA_B")
		gkey_a = make_stage3_group_key(wh_a, self.branch_1)
		gkey_b = make_stage3_group_key(wh_b, self.branch_2)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey_a, authoritative_warehouse=wh_a)
		ensure_stage3_group_row(group_key=gkey_b, authoritative_warehouse=wh_b)

		e_a = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			authoritative_warehouse=wh_a,
			stage3_group_key=gkey_a,
		)
		e_b = self._insert_inbox_row(
			branch_id=self.branch_2,
			branch_seq_id=1,
			status="STAGE2_DONE",
			authoritative_warehouse=wh_b,
			stage3_group_key=gkey_b,
		)
		frappe.db.commit()

		site = frappe.local.site
		sites_path = frappe.local.sites_path
		barrier = threading.Barrier(2)
		results: list[Any] = []
		errors: list[Exception] = []
		lock = threading.Lock()

		def _worker(label: str) -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				barrier.wait(timeout=10)
				claimed = claim_next_stage3_event(
					worker_id=f"s3-par-{label}-{self.tag}",
					group_keys=[gkey_a, gkey_b],
					branch_ids=[self.branch_1, self.branch_2],
					recover_missing_lanes=False,
				)
				with lock:
					results.append(claimed)
			except Exception as exc:
				with lock:
					errors.append(exc)
			finally:
				frappe.destroy()

		t1 = threading.Thread(target=_worker, args=("W1",))
		t2 = threading.Thread(target=_worker, args=("W2",))
		t1.start()
		t2.start()
		t1.join(timeout=20)
		t2.join(timeout=20)

		self.assertEqual(errors, [])
		self.assertEqual(len([r for r in results if r is not None]), 2)
		claimed_lanes = {r.group_key for r in results}
		claimed_events = {r.event_id for r in results}
		self.assertEqual(claimed_lanes, {gkey_a, gkey_b})
		self.assertEqual(claimed_events, {e_a, e_b})

	def test_09_fairness_last_served_at_rotation_and_chronological_head_order(self) -> None:
		wh_a = self._create_disposable_warehouse("FAIR_A")
		wh_b = self._create_disposable_warehouse("FAIR_B")
		gkey_a = make_stage3_group_key(wh_a, self.branch_1)
		gkey_b = make_stage3_group_key(wh_b, self.branch_2)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey_a, authoritative_warehouse=wh_a)
		ensure_stage3_group_row(group_key=gkey_b, authoritative_warehouse=wh_b)

		# Lane A has 2 events; Lane B has 1 event
		e_a_late = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="STAGE2_DONE",
			authoritative_warehouse=wh_a,
			stage3_group_key=gkey_a,
			posting_datetime=datetime(2026, 10, 20, 11, 0, 0),
		)
		e_a_early = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			authoritative_warehouse=wh_a,
			stage3_group_key=gkey_a,
			posting_datetime=datetime(2026, 10, 20, 9, 30, 0),
		)
		e_b_1 = self._insert_inbox_row(
			branch_id=self.branch_2,
			branch_seq_id=1,
			status="STAGE2_DONE",
			authoritative_warehouse=wh_b,
			stage3_group_key=gkey_b,
			posting_datetime=datetime(2026, 10, 20, 10, 0, 0),
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		# Claim 1 picks lexicographically first epoch lane (A) and its chronological head (e_a_early)
		c1 = claim_next_stage3_event(
			worker_id=f"s3-fair-1-{self.tag}",
			now=t0,
			group_keys=[gkey_a, gkey_b],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c1)
		self.assertEqual(c1.group_key, gkey_a)
		self.assertEqual(c1.event_id, e_a_early)

		# Release lane A cleanly so both lanes are IDLE again (lane A now has last_served_at = t0 > epoch)
		with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
			lock_and_verify_stage3_claim_in_tx(
				c1.group_key,
				c1.event_id,
				worker_id=c1.worker_id,
				claim_token=c1.claim_token,
				expected_group_fence_version=c1.group_fence_version,
				expected_event_fence_version=c1.event_fence_version,
				now=t0 + timedelta(seconds=1),
			)
			fenced_update_stage3_claim_in_tx(
				c1.group_key,
				c1.event_id,
				worker_id=c1.worker_id,
				claim_token=c1.claim_token,
				expected_group_fence_version=c1.group_fence_version,
				expected_event_fence_version=c1.event_fence_version,
				event_updates={"status": "PROCESSED", "processed_at": t0 + timedelta(seconds=1)},
				release_group=True,
				now=t0 + timedelta(seconds=1),
			)

		# Claim 2 MUST rotate to least-recently-served lane B (even though lane A still has e_a_late ready!)
		c2 = claim_next_stage3_event(
			worker_id=f"s3-fair-2-{self.tag}",
			now=t0 + timedelta(seconds=2),
			group_keys=[gkey_a, gkey_b],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c2)
		self.assertEqual(c2.group_key, gkey_b)
		self.assertEqual(c2.event_id, e_b_1)

		# Claim 3 now serves lane A's second event (e_a_late)
		c3 = claim_next_stage3_event(
			worker_id=f"s3-fair-3-{self.tag}",
			now=t0 + timedelta(seconds=3),
			group_keys=[gkey_a, gkey_b],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c3)
		self.assertEqual(c3.group_key, gkey_a)
		self.assertEqual(c3.event_id, e_a_late)

	def test_10_dual_l5_l3_fencing_increments_both_fences_and_rejects_stale_updates(self) -> None:
		wh = self._create_disposable_warehouse("FENCE")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			fence_version=5,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		claimed = claim_next_stage3_event(
			worker_id=f"s3-fence-{self.tag}",
			lease_ttl_seconds=360,
			now=t0,
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claimed)
		self.assertEqual(claimed.group_fence_version, 1)
		self.assertEqual(claimed.event_fence_version, 6)

		# Stale group fence -> FencingLostError
		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
				lock_and_verify_stage3_claim_in_tx(
					gkey,
					eid,
					worker_id=claimed.worker_id,
					claim_token=claimed.claim_token,
					expected_group_fence_version=0,
					expected_event_fence_version=claimed.event_fence_version,
					now=t0 + timedelta(seconds=5),
				)

		# Stale event fence -> FencingLostError
		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
				lock_and_verify_stage3_claim_in_tx(
					gkey,
					eid,
					worker_id=claimed.worker_id,
					claim_token=claimed.claim_token,
					expected_group_fence_version=claimed.group_fence_version,
					expected_event_fence_version=5,
					now=t0 + timedelta(seconds=5),
				)

		# Expired lease timestamp -> FencingLostError
		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
				lock_and_verify_stage3_claim_in_tx(
					gkey,
					eid,
					worker_id=claimed.worker_id,
					claim_token=claimed.claim_token,
					expected_group_fence_version=claimed.group_fence_version,
					expected_event_fence_version=claimed.event_fence_version,
					now=t0 + timedelta(seconds=361),
				)

		# Valid dual-fenced update increments BOTH L5 and L3 fences and releases L5 cleanly
		with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
			lock_and_verify_stage3_claim_in_tx(
				gkey,
				eid,
				worker_id=claimed.worker_id,
				claim_token=claimed.claim_token,
				expected_group_fence_version=claimed.group_fence_version,
				expected_event_fence_version=claimed.event_fence_version,
				now=t0 + timedelta(seconds=10),
			)
			new_gf, new_ef = fenced_update_stage3_claim_in_tx(
				gkey,
				eid,
				worker_id=claimed.worker_id,
				claim_token=claimed.claim_token,
				expected_group_fence_version=claimed.group_fence_version,
				expected_event_fence_version=claimed.event_fence_version,
				event_updates={"status": "PROCESSED", "processed_at": t0 + timedelta(seconds=10)},
				release_group=True,
				now=t0 + timedelta(seconds=10),
			)

		self.assertEqual(new_gf, 2)
		self.assertEqual(new_ef, 7)
		g_after = self._fetch_group_row(gkey)
		self.assertEqual(g_after["status"], "IDLE")
		self.assertEqual(int(g_after["fence_version"]), 2)
		self.assertIsNone(g_after["current_event_id"])
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid, "fence_version")), 7)

	def test_11_guarded_l5_release_owned_vs_reclaimed_noop(self) -> None:
		wh = self._create_disposable_warehouse("GREL")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		e1 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		e2 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="STAGE2_DONE",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 11, 0, 0),
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		c1 = claim_next_stage3_event(
			worker_id=f"s3-grel-A-{self.tag}",
			now=t0,
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c1)
		self.assertEqual(c1.event_id, e1)

		# Wrong token / wrong fence / wrong event_id -> 0-row safe no-op
		self.assertFalse(
			release_stage3_group_if_still_owned(
				gkey,
				worker_id=c1.worker_id,
				claim_token="wrong-token",
				current_event_id=c1.event_id,
				expected_group_fence_version=c1.group_fence_version,
			)
		)
		self.assertFalse(
			release_stage3_group_if_still_owned(
				gkey,
				worker_id=c1.worker_id,
				claim_token=c1.claim_token,
				current_event_id=c1.event_id,
				expected_group_fence_version=c1.group_fence_version + 99,
			)
		)
		self.assertEqual(self._fetch_group_row(gkey)["status"], "LOCKED")

		# Exact match when Worker A still owns L5 -> releases cleanly to IDLE & bumps fence
		self.assertTrue(
			release_stage3_group_if_still_owned(
				gkey,
				worker_id=c1.worker_id,
				claim_token=c1.claim_token,
				current_event_id=c1.event_id,
				expected_group_fence_version=c1.group_fence_version,
			)
		)
		g_idle = self._fetch_group_row(gkey)
		self.assertEqual(g_idle["status"], "IDLE")
		self.assertEqual(int(g_idle["fence_version"]), c1.group_fence_version + 1)

		# Worker B now claims the same lane for e2
		c2 = claim_next_stage3_event(
			worker_id=f"s3-grel-B-{self.tag}",
			now=t0 + timedelta(seconds=5),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c2)
		self.assertEqual(c2.event_id, e2)

		# Stale Worker A re-attempting guarded release MUST be a safe no-op without touching Worker B!
		self.assertFalse(
			release_stage3_group_if_still_owned(
				gkey,
				worker_id=c1.worker_id,
				claim_token=c1.claim_token,
				current_event_id=c1.event_id,
				expected_group_fence_version=c1.group_fence_version,
			)
		)
		g_b = self._fetch_group_row(gkey)
		self.assertEqual(g_b["status"], "LOCKED")
		self.assertEqual(g_b["locked_by"], c2.worker_id)
		self.assertEqual(g_b["claim_token"], c2.claim_token)
		self.assertEqual(g_b["current_event_id"], e2)

	# -----------------------------------------------------------------------
	# Step 1C: Stage 3 Dependency Gate Tests
	# -----------------------------------------------------------------------

	def test_12_unmet_stage3_dependency_defers_linked_return_and_unblocks_on_processed_anchor(
		self,
	) -> None:
		wh = self._create_disposable_warehouse("DEP12")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		orig_name = f"ACC-PSINV-S3-ORIG-{self.tag}"
		ret_name = f"ACC-PSINV-S3-RET-{self.tag}"
		orig_key = make_anchor_doc_key("POS Invoice", orig_name)
		ret_key = make_anchor_doc_key("POS Invoice", ret_name)
		self._created_anchor_keys.extend([orig_key, ret_key])

		ret_eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="STAGE2_DONE",
			source_doctype="POS Invoice",
			source_docname=ret_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			unmet_stage3_deps=0,  # deliberately stale 0 to prove Stage 3 gate catches unmet L8 edge
		)
		t0 = datetime(2026, 10, 20, 12, 0, 0)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
			)
			VALUES (%s, %s, 'POS Invoice', %s, 'PROCESSED', 'STAGE3', 0, NULL, %s)
			""",
			(ret_eid, self.branch_1, orig_name, t0),
		)
		frappe.db.commit()

		# Claim linked return -> Stage 3 gate MUST defer back to STAGE2_DONE (unmet_stage3_deps=1) and release L5
		c1 = claim_next_stage3_event(
			worker_id=f"s3-dep12-1-{self.tag}",
			now=t0,
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c1)
		self.assertEqual(c1.event_id, ret_eid)

		ev1 = evaluate_claimed_stage3_dependencies(
			c1.group_key,
			c1.event_id,
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			now=t0 + timedelta(seconds=1),
		)
		self.assertEqual(ev1.outcome, "DEFERRED_UNMET")
		self.assertEqual(ev1.unmet_stage3_deps, 1)
		self.assertEqual(ev1.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(ev1.new_group_status, "IDLE")
		self.assertEqual(ev1.new_group_fence_version, c1.group_fence_version + 1)
		self.assertEqual(ev1.new_event_fence_version, c1.event_fence_version + 1)
		self.assertIn(f"{orig_key}@PROCESSED", ev1.missing_or_unmet)

		# Must NOT spin-claim while unmet_stage3_deps == 1
		c_spin = claim_next_stage3_event(
			worker_id=f"s3-dep12-spin-{self.tag}",
			now=t0 + timedelta(seconds=2),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNone(c_spin)

		# Now original POS Invoice completes Stage 3 (L7 processed=1 -> L8 satisfied -> L9 recompute)
		with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
			satisfy_anchor_in_tx(
				"POS Invoice",
				orig_name,
				stage="PROCESSED",
				branch_id=self.branch_1,
				now=t0 + timedelta(seconds=3),
			)
		drain_dependency_recompute_batch(now=t0 + timedelta(seconds=4), limit=50)

		frappe.db.rollback()
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ret_eid, "unmet_stage3_deps")), 0)

		# Linked return is now claimable and passes Stage 3 dependency gate as READY
		c2 = claim_next_stage3_event(
			worker_id=f"s3-dep12-2-{self.tag}",
			now=t0 + timedelta(seconds=5),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c2)
		self.assertEqual(c2.event_id, ret_eid)

		ev2 = evaluate_claimed_stage3_dependencies(
			c2.group_key,
			c2.event_id,
			worker_id=c2.worker_id,
			claim_token=c2.claim_token,
			expected_group_fence_version=c2.group_fence_version,
			expected_event_fence_version=c2.event_fence_version,
			now=t0 + timedelta(seconds=6),
		)
		self.assertEqual(ev2.outcome, "READY")
		self.assertEqual(ev2.unmet_stage3_deps, 0)
		self.assertEqual(ev2.new_inbox_status, "STAGE3_PROCESSING")
		self.assertEqual(ev2.new_group_status, "LOCKED")
		self.assertEqual(self._fetch_group_row(gkey)["status"], "LOCKED")

	def test_13_upstream_dead_letter_blocks_stage3_event_with_resume_stage2_done_and_l10_enqueue(
		self,
	) -> None:
		wh = self._create_disposable_warehouse("DEP13")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		orig_name = f"ACC-PSINV-S3-DLQ-ORIG-{self.tag}"
		ret_name = f"ACC-PSINV-S3-DLQ-RET-{self.tag}"
		close_name = f"POS-CLO-S3-DLQ-{self.tag}"
		self._created_anchor_keys.extend(
			[
				make_anchor_doc_key("POS Invoice", orig_name),
				make_anchor_doc_key("POS Invoice", ret_name),
				make_anchor_doc_key("POS Closing Entry", close_name),
			]
		)
		self._created_dlq_roots.extend(
			[
				("POS Invoice", orig_name),
				("POS Invoice", ret_name),
				("POS Closing Entry", close_name),
			]
		)

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		orig_dlq_eid = f"EV-DLQ-ORIG-{self.tag}"

		# Mark upstream original invoice anchor as dead-lettered (L10 worker hasn't drained yet,
		# so Stage 3 gate discovers the poisoned L7 anchor directly)
		with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
			mark_anchor_dead_letter_in_tx(
				"POS Invoice",
				orig_name,
				dead_letter_event_id=orig_dlq_eid,
				now=t0,
			)

		ret_eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="STAGE2_DONE",
			source_doctype="POS Invoice",
			source_docname=ret_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			unmet_stage3_deps=0,
		)
		close_eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=3,
			status="RECEIVED",
			event_type="POS_CLOSING_SUBMIT",
			source_doctype="POS Closing Entry",
			source_docname=close_name,
			authoritative_warehouse=None,
			stage3_group_key=None,
		)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
			)
			VALUES
				(%s, %s, 'POS Invoice', %s, 'PROCESSED', 'STAGE3', 0, NULL, %s),
				(%s, %s, 'POS Invoice', %s, 'STAGE2', 'STAGE2', 0, NULL, %s)
			""",
			(ret_eid, self.branch_1, orig_name, t0, close_eid, self.branch_1, ret_name, t0),
		)
		frappe.db.commit()

		c1 = claim_next_stage3_event(
			worker_id=f"s3-dep13-{self.tag}",
			now=t0 + timedelta(seconds=1),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c1)

		ev = evaluate_claimed_stage3_dependencies(
			c1.group_key,
			c1.event_id,
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			now=t0 + timedelta(seconds=2),
		)
		self.assertEqual(ev.outcome, "BLOCKED_PERMANENT")
		self.assertEqual(ev.new_inbox_status, "BLOCKED_BY_DEPENDENCY")
		self.assertEqual(ev.new_group_status, "IDLE")
		self.assertTrue(ev.dlq_propagation_enqueued)
		self.assertEqual(ev.new_group_fence_version, c1.group_fence_version + 1)
		self.assertEqual(ev.new_event_fence_version, c1.event_fence_version + 1)

		frappe.db.rollback()
		ret_row = frappe.db.get_value(
			"Branch Sync Inbox",
			ret_eid,
			["status", "resume_status", "locked_by", "claim_token", "blocked_reason_summary"],
			as_dict=True,
		)
		self.assertEqual(ret_row["status"], "BLOCKED_BY_DEPENDENCY")
		self.assertEqual(ret_row["resume_status"], "STAGE2_DONE")
		self.assertIsNone(ret_row["locked_by"])
		self.assertIsNone(ret_row["claim_token"])
		self.assertIn(orig_dlq_eid, ret_row["blocked_reason_summary"] or "")

		own_anchor = frappe.db.sql(
			"SELECT `blocked_by_upstream` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
			(make_anchor_doc_key("POS Invoice", ret_name),),
			as_dict=True,
		)
		self.assertEqual(len(own_anchor), 1)
		self.assertEqual(int(own_anchor[0]["blocked_by_upstream"]), 1)
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

		# Downstream POS Closing Entry is subsequently blocked by L10 propagation
		for _ in range(5):
			r_l10 = process_dlq_propagation_batch(now=t0 + timedelta(seconds=3), batch_limit=50)
			if r_l10.task_id is None:
				break
		frappe.db.rollback()
		self.assertEqual(
			frappe.db.get_value("Branch Sync Inbox", close_eid, "status"),
			"BLOCKED_BY_DEPENDENCY",
		)

	def test_14_register_missing_stage3_dependency_and_defer_plus_stale_fence_rejection(
		self,
	) -> None:
		wh = self._create_disposable_warehouse("DEP14")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		orig_name = f"ACC-PSINV-S3-RT-ORIG-{self.tag}"
		ret_name = f"ACC-PSINV-S3-RT-RET-{self.tag}"
		self._created_anchor_keys.extend(
			[
				make_anchor_doc_key("POS Invoice", orig_name),
				make_anchor_doc_key("POS Invoice", ret_name),
			]
		)

		ret_eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			source_doctype="POS Invoice",
			source_docname=ret_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		c1 = claim_next_stage3_event(
			worker_id=f"s3-dep14-{self.tag}",
			now=t0,
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c1)

		# Stale fence MUST raise FencingLostError without mutating L3, L5, or L8
		with self.assertRaises(FencingLostError):
			register_missing_stage3_dependency_and_defer(
				c1.group_key,
				c1.event_id,
				worker_id=c1.worker_id,
				claim_token=c1.claim_token,
				expected_group_fence_version=c1.group_fence_version + 5,
				expected_event_fence_version=c1.event_fence_version,
				depends_on_doctype="POS Invoice",
				depends_on_name=orig_name,
				required_stage="PROCESSED",
				now=t0 + timedelta(seconds=1),
			)
		frappe.db.rollback()
		dep_count_after_reject = frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s",
			(ret_eid,),
		)[0][0]
		self.assertEqual(int(dep_count_after_reject), 0)
		self.assertEqual(self._fetch_group_row(gkey)["status"], "LOCKED")

		# Valid call inserts L8 STAGE3 edge, defers to STAGE2_DONE (unmet_stage3_deps=1), releases L5
		res = register_missing_stage3_dependency_and_defer(
			c1.group_key,
			c1.event_id,
			worker_id=c1.worker_id,
			claim_token=c1.claim_token,
			expected_group_fence_version=c1.group_fence_version,
			expected_event_fence_version=c1.event_fence_version,
			depends_on_doctype="POS Invoice",
			depends_on_name=orig_name,
			required_stage="PROCESSED",
			now=t0 + timedelta(seconds=2),
		)
		self.assertEqual(res.outcome, "DEFERRED_UNMET")
		self.assertEqual(res.unmet_stage3_deps, 1)
		self.assertEqual(res.new_inbox_status, "STAGE2_DONE")
		self.assertEqual(res.new_group_status, "IDLE")

		frappe.db.rollback()
		edges = frappe.db.sql(
			"""
			SELECT `depends_on_doctype`, `depends_on_name`, `required_stage`, `applies_to_stage`, `is_satisfied`
			FROM `jk_sync_dependency`
			WHERE `event_id` = %s
			""",
			(ret_eid,),
			as_dict=True,
		)
		self.assertEqual(len(edges), 1)
		self.assertEqual(edges[0]["depends_on_name"], orig_name)
		self.assertEqual(edges[0]["required_stage"], "PROCESSED")
		self.assertEqual(edges[0]["applies_to_stage"], "STAGE3")
		self.assertEqual(int(edges[0]["is_satisfied"]), 0)

	# -----------------------------------------------------------------------
	# Step 1D: Lease Expiry Recovery & L10 vs Stage 3 L5/L3 Race Tests
	# -----------------------------------------------------------------------

	def test_15_expired_l5_and_l3_lease_recovery_and_stale_worker_rejection(self) -> None:
		wh = self._create_disposable_warehouse("REC15")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		doc_retry = f"ACC-PSINV-S3-R15A-{self.tag}"
		doc_dlq = f"ACC-PSINV-S3-R15B-{self.tag}"
		self._created_anchor_keys.extend(
			[
				make_anchor_doc_key("POS Invoice", doc_retry),
				make_anchor_doc_key("POS Invoice", doc_dlq),
			]
		)
		self._created_dlq_roots.append(("POS Invoice", doc_dlq))

		e1 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			source_doctype="POS Invoice",
			source_docname=doc_retry,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		c1 = claim_next_stage3_event(
			worker_id=f"s3-zombie-{self.tag}",
			lease_ttl_seconds=60,
			now=t0,
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c1)
		self.assertEqual(c1.event_id, e1)

		# Before expiry: recovery must do nothing
		no_rec = recover_expired_stage3_leases(now=t0 + timedelta(seconds=30), group_keys=[gkey])
		self.assertEqual(no_rec.recovered_groups, ())
		self.assertEqual(no_rec.recovered_events, ())

		# After expiry: Pass 1 recovers L5 -> IDLE & L3 -> STAGE3_RETRY_WAIT and bumps both fences
		rec1 = recover_expired_stage3_leases(
			now=t0 + timedelta(seconds=61),
			max_retries=5,
			group_keys=[gkey],
		)
		self.assertEqual(len(rec1.recovered_groups), 1)
		self.assertEqual(len(rec1.recovered_events), 1)
		self.assertEqual(rec1.recovered_events[0]["new_status"], "STAGE3_RETRY_WAIT")
		self.assertEqual(rec1.recovered_events[0]["retry_count"], 1)
		self.assertEqual(rec1.recovered_groups[0]["new_group_fence_version"], c1.group_fence_version + 1)
		self.assertEqual(rec1.recovered_events[0]["new_fence_version"], c1.event_fence_version + 1)

		# Stale zombie worker MUST be rejected on dual-fenced verification
		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
				lock_and_verify_stage3_claim_in_tx(
					c1.group_key,
					c1.event_id,
					worker_id=c1.worker_id,
					claim_token=c1.claim_token,
					expected_group_fence_version=c1.group_fence_version,
					expected_event_fence_version=c1.event_fence_version,
					now=t0 + timedelta(seconds=62),
				)

		# Now test retry exhaustion -> DEAD_LETTER + L7 anchor poisoning + L10 BLOCK enqueue
		e2 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="STAGE2_DONE",
			source_doctype="POS Invoice",
			source_docname=doc_dlq,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 9, 0, 0),
		)
		frappe.db.sql("UPDATE `tabBranch Sync Inbox` SET `retry_count` = 4 WHERE `name` = %s", (e2,))
		frappe.db.commit()

		c2 = claim_next_stage3_event(
			worker_id=f"s3-exhaust-{self.tag}",
			lease_ttl_seconds=60,
			now=t0 + timedelta(seconds=70),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c2)
		self.assertEqual(c2.event_id, e2)

		rec2 = recover_expired_stage3_leases(
			now=t0 + timedelta(seconds=135),
			max_retries=5,
			group_keys=[gkey],
		)
		self.assertEqual(len(rec2.recovered_events), 1)
		self.assertEqual(rec2.recovered_events[0]["new_status"], "DEAD_LETTER")
		self.assertTrue(rec2.recovered_events[0]["dlq_propagation_enqueued"])

		frappe.db.rollback()
		e2_row = frappe.db.get_value(
			"Branch Sync Inbox",
			e2,
			["status", "failed_stage", "retry_count", "locked_by"],
			as_dict=True,
		)
		self.assertEqual(e2_row["status"], "DEAD_LETTER")
		self.assertEqual(e2_row["failed_stage"], "STAGE3")
		self.assertEqual(int(e2_row["retry_count"]), 5)
		self.assertIsNone(e2_row["locked_by"])

		anchor = frappe.db.sql(
			"SELECT `own_dead_letter_event_id` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
			(make_anchor_doc_key("POS Invoice", doc_dlq),),
			as_dict=True,
		)
		self.assertEqual(len(anchor), 1)
		self.assertEqual(anchor[0]["own_dead_letter_event_id"], e2)

	def test_16_orphan_expired_l3_recovery_and_preservation_of_l10_state(self) -> None:
		wh_a = self._create_disposable_warehouse("ORPH16A")
		wh_b = self._create_disposable_warehouse("ORPH16B")
		gkey_a = make_stage3_group_key(wh_a, self.branch_1)
		gkey_b = make_stage3_group_key(wh_b, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey_a, authoritative_warehouse=wh_a)
		ensure_stage3_group_row(group_key=gkey_b, authoritative_warehouse=wh_b)

		t0 = datetime(2026, 10, 20, 12, 0, 0)

		# Case A: Orphan expired L3 in STAGE3_PROCESSING while L5 is already IDLE
		e_orphan = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			authoritative_warehouse=wh_a,
			stage3_group_key=gkey_a,
		)
		frappe.db.commit()
		ca = claim_next_stage3_event(
			worker_id=f"s3-orph-{self.tag}",
			lease_ttl_seconds=30,
			now=t0,
			group_keys=[gkey_a],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(ca)
		# Release L5 only -> leaves L3 orphaned in STAGE3_PROCESSING
		self.assertTrue(
			release_stage3_group_if_still_owned(
				gkey_a,
				worker_id=ca.worker_id,
				claim_token=ca.claim_token,
				current_event_id=ca.event_id,
				expected_group_fence_version=ca.group_fence_version,
			)
		)

		# Case B: Expired L5 pointing to an event already moved to BLOCKED_BY_DEPENDENCY by L10
		e_blocked = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="STAGE2_DONE",
			authoritative_warehouse=wh_b,
			stage3_group_key=gkey_b,
		)
		frappe.db.commit()
		cb = claim_next_stage3_event(
			worker_id=f"s3-pres-{self.tag}",
			lease_ttl_seconds=30,
			now=t0,
			group_keys=[gkey_b],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(cb)
		# Simulate L10 transitioning L3 to BLOCKED_BY_DEPENDENCY & bumping L3 fence
		frappe.db.sql(
			"""
			UPDATE `tabBranch Sync Inbox`
			SET `status` = 'BLOCKED_BY_DEPENDENCY',
				`resume_status` = 'STAGE2_DONE',
				`locked_by` = NULL,
				`claim_token` = NULL,
				`lease_expires_at` = NULL,
				`fence_version` = `fence_version` + 1
			WHERE `name` = %s
			""",
			(e_blocked,),
		)
		frappe.db.commit()
		blocked_fence_before = int(frappe.db.get_value("Branch Sync Inbox", e_blocked, "fence_version"))

		# Run recovery after expiry
		rec = recover_expired_stage3_leases(
			now=t0 + timedelta(seconds=31),
			group_keys=[gkey_a, gkey_b],
		)
		# Pass 1 reset gkey_b to IDLE and PRESERVED e_blocked (did NOT overwrite BLOCKED_BY_DEPENDENCY)
		self.assertEqual([g["group_key"] for g in rec.recovered_groups], [gkey_b])
		self.assertEqual(rec.recovered_events, ())
		self.assertEqual(len(rec.preserved_events), 1)
		self.assertEqual(rec.preserved_events[0]["event_id"], e_blocked)
		self.assertEqual(rec.preserved_events[0]["preserved_status"], "BLOCKED_BY_DEPENDENCY")

		# Pass 2 recovered the orphaned e_orphan to STAGE3_RETRY_WAIT
		self.assertEqual(len(rec.orphan_events_recovered), 1)
		self.assertEqual(rec.orphan_events_recovered[0]["event_id"], e_orphan)
		self.assertEqual(rec.orphan_events_recovered[0]["new_status"], "STAGE3_RETRY_WAIT")

		frappe.db.rollback()
		self.assertEqual(self._fetch_group_row(gkey_b)["status"], "IDLE")
		self.assertEqual(
			frappe.db.get_value("Branch Sync Inbox", e_blocked, "status"),
			"BLOCKED_BY_DEPENDENCY",
		)
		self.assertEqual(
			int(frappe.db.get_value("Branch Sync Inbox", e_blocked, "fence_version")),
			blocked_fence_before,
		)
		self.assertEqual(
			frappe.db.get_value("Branch Sync Inbox", e_orphan, "status"),
			"STAGE3_RETRY_WAIT",
		)

	def test_17_concurrent_l10_propagation_vs_stage3_l5_l3_fencing_race_real_mariadb(self) -> None:
		"""Mandatory real-MariaDB multi-connection race test:
		L10 BLOCK propagation vs active Stage 3 L5/L3 claim, covering BOTH:
		- Sub-case A: Worker A calls guarded L5 release -> succeeds (True) -> Worker B claims G immediately.
		- Sub-case B: Worker B already owns G after recovery -> stale Worker A calls guarded L5 release
		  -> safe 0-row no-op (False) -> Worker B's claim remains 100% intact.
		"""
		wh = self._create_disposable_warehouse("RACE17")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		orig_1 = f"ACC-PSINV-R17-ORIG1-{self.tag}"
		ret_1 = f"ACC-PSINV-R17-RET1-{self.tag}"
		orig_2 = f"ACC-PSINV-R17-ORIG2-{self.tag}"
		ret_2 = f"ACC-PSINV-R17-RET2-{self.tag}"
		self._created_anchor_keys.extend(
			[
				make_anchor_doc_key("POS Invoice", orig_1),
				make_anchor_doc_key("POS Invoice", ret_1),
				make_anchor_doc_key("POS Invoice", orig_2),
				make_anchor_doc_key("POS Invoice", ret_2),
			]
		)
		self._created_dlq_roots.extend(
			[
				("POS Invoice", orig_1),
				("POS Invoice", ret_1),
				("POS Invoice", orig_2),
				("POS Invoice", ret_2),
			]
		)

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		e1 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			source_doctype="POS Invoice",
			source_docname=ret_1,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 9, 0, 0),
		)
		e2 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="STAGE2_DONE",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 10, 0, 0),
		)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
			)
			VALUES (%s, %s, 'POS Invoice', %s, 'PROCESSED', 'STAGE3', 0, NULL, %s)
			""",
			(e1, self.branch_1, orig_1, t0),
		)
		frappe.db.commit()

		# Step 1: Worker A (Conn 1) claims lane G + E1
		claim_a = claim_next_stage3_event(
			worker_id=f"s3-race-A-{self.tag}",
			lease_ttl_seconds=360,
			now=t0,
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claim_a)
		self.assertEqual(claim_a.event_id, e1)

		# Step 2: Separate MariaDB connection (Conn 2) dead-letters ORIG_1 and runs L10 BLOCK propagation
		site = frappe.local.site
		sites_path = frappe.local.sites_path
		conn2_errors: list[Exception] = []

		def _run_l10_block(root_name: str, dlq_eid: str, ts_val: datetime) -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
					mark_anchor_dead_letter_in_tx(
						"POS Invoice",
						root_name,
						dead_letter_event_id=dlq_eid,
						now=ts_val,
					)
				for _ in range(5):
					r_l10 = process_dlq_propagation_batch(now=ts_val + timedelta(seconds=1), batch_limit=50)
					if r_l10.task_id is None:
						break
			except Exception as exc:
				conn2_errors.append(exc)
			finally:
				frappe.destroy()

		t_l10 = threading.Thread(
			target=_run_l10_block,
			args=(orig_1, f"EV-R17-DLQ1-{self.tag}", t0 + timedelta(seconds=2)),
		)
		t_l10.start()
		t_l10.join(timeout=20)
		self.assertEqual(conn2_errors, [])

		# Verify L10 moved E1 to BLOCKED_BY_DEPENDENCY (resume_status='STAGE2_DONE', fence bumped) without touching L5
		frappe.db.rollback()
		e1_after_l10 = frappe.db.get_value(
			"Branch Sync Inbox",
			e1,
			["status", "resume_status", "fence_version"],
			as_dict=True,
		)
		self.assertEqual(e1_after_l10["status"], "BLOCKED_BY_DEPENDENCY")
		self.assertEqual(e1_after_l10["resume_status"], "STAGE2_DONE")
		self.assertEqual(int(e1_after_l10["fence_version"]), claim_a.event_fence_version + 1)
		self.assertEqual(self._fetch_group_row(gkey)["status"], "LOCKED")

		# Step 3: Worker A attempts dual-fenced verification -> MUST fail with FencingLostError
		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
				lock_and_verify_stage3_claim_in_tx(
					claim_a.group_key,
					claim_a.event_id,
					worker_id=claim_a.worker_id,
					claim_token=claim_a.claim_token,
					expected_group_fence_version=claim_a.group_fence_version,
					expected_event_fence_version=claim_a.event_fence_version,
					now=t0 + timedelta(seconds=5),
				)
		# Verify E1 remained untouched in BLOCKED_BY_DEPENDENCY
		frappe.db.rollback()
		self.assertEqual(
			frappe.db.get_value("Branch Sync Inbox", e1, "status"),
			"BLOCKED_BY_DEPENDENCY",
		)

		# Sub-case A: Worker A calls guarded L5 release -> True -> Worker B immediately claims G for E2
		released_a = release_stage3_group_if_still_owned(
			claim_a.group_key,
			worker_id=claim_a.worker_id,
			claim_token=claim_a.claim_token,
			current_event_id=claim_a.event_id,
			expected_group_fence_version=claim_a.group_fence_version,
		)
		self.assertTrue(released_a)
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

		claim_b = claim_next_stage3_event(
			worker_id=f"s3-race-B-{self.tag}",
			lease_ttl_seconds=360,
			now=t0 + timedelta(seconds=6),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claim_b)
		self.assertEqual(claim_b.event_id, e2)

		# Complete E2 cleanly so G is IDLE for Sub-case B
		with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
			lock_and_verify_stage3_claim_in_tx(
				claim_b.group_key,
				claim_b.event_id,
				worker_id=claim_b.worker_id,
				claim_token=claim_b.claim_token,
				expected_group_fence_version=claim_b.group_fence_version,
				expected_event_fence_version=claim_b.event_fence_version,
				now=t0 + timedelta(seconds=7),
			)
			fenced_update_stage3_claim_in_tx(
				claim_b.group_key,
				claim_b.event_id,
				worker_id=claim_b.worker_id,
				claim_token=claim_b.claim_token,
				expected_group_fence_version=claim_b.group_fence_version,
				expected_event_fence_version=claim_b.event_fence_version,
				event_updates={"status": "PROCESSED", "processed_at": t0 + timedelta(seconds=7)},
				release_group=True,
				now=t0 + timedelta(seconds=7),
			)

		# Sub-case B: Worker A2 claims E3, L10 blocks E3, lease expires & recovers, Worker B2 claims E4,
		# THEN stale Worker A2 attempts guarded L5 release -> MUST return False without disturbing Worker B2!
		e3 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=3,
			status="STAGE2_DONE",
			source_doctype="POS Invoice",
			source_docname=ret_2,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 11, 0, 0),
		)
		e4 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=4,
			status="STAGE2_DONE",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 11, 30, 0),
		)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
			)
			VALUES (%s, %s, 'POS Invoice', %s, 'PROCESSED', 'STAGE3', 0, NULL, %s)
			""",
			(e3, self.branch_1, orig_2, t0),
		)
		frappe.db.commit()

		claim_a2 = claim_next_stage3_event(
			worker_id=f"s3-race-A2-{self.tag}",
			lease_ttl_seconds=30,
			now=t0 + timedelta(seconds=10),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claim_a2)
		self.assertEqual(claim_a2.event_id, e3)

		t_l10_b = threading.Thread(
			target=_run_l10_block,
			args=(orig_2, f"EV-R17-DLQ2-{self.tag}", t0 + timedelta(seconds=12)),
		)
		t_l10_b.start()
		t_l10_b.join(timeout=20)
		self.assertEqual(conn2_errors, [])

		# Lane G expires -> recovery resets L5 while preserving E3's BLOCKED_BY_DEPENDENCY state
		rec_b = recover_expired_stage3_leases(
			now=t0 + timedelta(seconds=50),
			group_keys=[gkey],
		)
		self.assertEqual(len(rec_b.recovered_groups), 1)
		self.assertEqual(len(rec_b.preserved_events), 1)

		# Worker B2 claims lane G for E4
		claim_b2 = claim_next_stage3_event(
			worker_id=f"s3-race-B2-{self.tag}",
			lease_ttl_seconds=360,
			now=t0 + timedelta(seconds=51),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claim_b2)
		self.assertEqual(claim_b2.event_id, e4)

		# Stale Worker A2 now wakes up and calls guarded L5 release -> MUST be 0-row no-op (False)
		released_stale = release_stage3_group_if_still_owned(
			claim_a2.group_key,
			worker_id=claim_a2.worker_id,
			claim_token=claim_a2.claim_token,
			current_event_id=claim_a2.event_id,
			expected_group_fence_version=claim_a2.group_fence_version,
		)
		self.assertFalse(released_stale)

		frappe.db.rollback()
		g_final = self._fetch_group_row(gkey)
		self.assertEqual(g_final["status"], "LOCKED")
		self.assertEqual(g_final["locked_by"], claim_b2.worker_id)
		self.assertEqual(g_final["claim_token"], claim_b2.claim_token)
		self.assertEqual(g_final["current_event_id"], e4)
		self.assertEqual(int(g_final["fence_version"]), claim_b2.group_fence_version)

	def test_18_concurrent_stage3_claims_and_l10_block_propagation_no_deadlock(self) -> None:
		"""Real-MariaDB concurrency stress test: Stage 3 claims (L5 -> L3) running concurrently
		with L10 BLOCK propagation (L10 -> L3 -> L7) across multiple lanes produce zero deadlocks.
		"""
		t0 = datetime(2026, 10, 20, 12, 0, 0)
		gkeys: list[str] = []
		eids: list[str] = []
		orig_name = f"ACC-PSINV-R18-ORIG-{self.tag}"
		self._created_anchor_keys.append(make_anchor_doc_key("POS Invoice", orig_name))
		self._created_dlq_roots.append(("POS Invoice", orig_name))

		for idx in range(4):
			wh = self._create_disposable_warehouse(f"STRESS18_{idx}")
			gkey = make_stage3_group_key(wh, self.branch_1)
			frappe.db.commit()
			ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)
			gkeys.append(gkey)

			ret_name = f"ACC-PSINV-R18-RET-{idx}-{self.tag}"
			self._created_anchor_keys.append(make_anchor_doc_key("POS Invoice", ret_name))
			self._created_dlq_roots.append(("POS Invoice", ret_name))
			eid = self._insert_inbox_row(
				branch_id=self.branch_1,
				branch_seq_id=idx + 1,
				status="STAGE2_DONE",
				source_doctype="POS Invoice",
				source_docname=ret_name,
				authoritative_warehouse=wh,
				stage3_group_key=gkey,
			)
			eids.append(eid)
			frappe.db.sql(
				"""
				INSERT INTO `jk_sync_dependency` (
					`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
					`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
				)
				VALUES (%s, %s, 'POS Invoice', %s, 'PROCESSED', 'STAGE3', 0, NULL, %s)
				""",
				(eid, self.branch_1, orig_name, t0),
			)

		with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
			mark_anchor_dead_letter_in_tx(
				"POS Invoice",
				orig_name,
				dead_letter_event_id=f"EV-R18-DLQ-{self.tag}",
				now=t0,
			)
		frappe.db.commit()

		site = frappe.local.site
		sites_path = frappe.local.sites_path
		barrier = threading.Barrier(2)
		errors: list[Exception] = []
		claimed_list: list[Any] = []
		lock = threading.Lock()

		def _claimer() -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				barrier.wait(timeout=10)
				for i in range(4):
					c = claim_next_stage3_event(
						worker_id=f"s3-stress-{i}-{self.tag}",
						now=t0 + timedelta(seconds=1),
						group_keys=gkeys,
						recover_missing_lanes=False,
					)
					if c is not None:
						with lock:
							claimed_list.append(c)
			except Exception as exc:
				with lock:
					errors.append(exc)
			finally:
				frappe.destroy()

		def _propagator() -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				barrier.wait(timeout=10)
				for _ in range(10):
					r_l10 = process_dlq_propagation_batch(now=t0 + timedelta(seconds=1), batch_limit=50)
					if r_l10.task_id is None:
						break
			except Exception as exc:
				with lock:
					errors.append(exc)
			finally:
				frappe.destroy()

		t1 = threading.Thread(target=_claimer)
		t2 = threading.Thread(target=_propagator)
		t1.start()
		t2.start()
		t1.join(timeout=30)
		t2.join(timeout=30)

		self.assertEqual(errors, [])

		# Every event must end up BLOCKED_BY_DEPENDENCY (L10) and any claimed lane can be safely guarded-released
		for c in claimed_list:
			release_stage3_group_if_still_owned(
				c.group_key,
				worker_id=c.worker_id,
				claim_token=c.claim_token,
				current_event_id=c.event_id,
				expected_group_fence_version=c.group_fence_version,
			)

		frappe.db.rollback()
		for eid in eids:
			self.assertEqual(
				frappe.db.get_value("Branch Sync Inbox", eid, "status"),
				"BLOCKED_BY_DEPENDENCY",
			)
		for gkey in gkeys:
			self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

	# -----------------------------------------------------------------------
	# Deterministic Two-Connection MariaDB L7 Lock-Order TOCTOU Tests
	# -----------------------------------------------------------------------

	def test_19_l7_toctou_dependency_evaluation_sorted_locks_no_deadlock(self) -> None:
		"""Deterministic two-connection MariaDB test for evaluate_claimed_stage3_dependencies():
		Own key A < upstream key B; Conn 1 establishes REPEATABLE-READ snapshot before B is
		dead-lettered, Conn 2 commits B's dead-letter state, Conn 1 resumes and MUST lock
		A (FOR UPDATE) strictly before B (LOCK IN SHARE MODE) with zero late fallback inserts.
		"""
		wh = self._create_disposable_warehouse("TOCTOU19")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		own_name = f"ACC-PSINV-A-{self.tag}"
		up_name = f"ACC-PSINV-B-{self.tag}"
		own_key = make_anchor_doc_key("POS Invoice", own_name)
		up_key = make_anchor_doc_key("POS Invoice", up_name)
		self.assertLess(own_key, up_key)
		self._created_anchor_keys.extend([own_key, up_key])
		self._created_dlq_roots.extend([("POS Invoice", own_name), ("POS Invoice", up_name)])

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		# Pre-seed both anchors as healthy (not dead-lettered) prior to Conn 1's snapshot
		for dk in (own_key, up_key):
			frappe.db.sql(
				"""
				INSERT IGNORE INTO `jk_sync_dep_anchor` (
					`doc_key`, `stage2_done`, `processed`,
					`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
				)
				VALUES (%s, 1, 0, NULL, 0, %s)
				""",
				(dk, t0),
			)

		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			source_doctype="POS Invoice",
			source_docname=own_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			unmet_stage3_deps=0,
		)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
			)
			VALUES (%s, %s, 'POS Invoice', %s, 'PROCESSED', 'STAGE3', 0, NULL, %s)
			""",
			(eid, self.branch_1, up_name, t0),
		)
		frappe.db.commit()

		claimed = claim_next_stage3_event(
			worker_id=f"s3-toctou19-{self.tag}",
			now=t0 + timedelta(seconds=1),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claimed)

		# Conn 2 thread: waits until Conn 1 has established its REPEATABLE-READ snapshot,
		# then dead-letters upstream anchor B and commits on a genuinely separate connection.
		site = frappe.local.site
		sites_path = frappe.local.sites_path
		snapshot_ready = threading.Event()
		dlq_committed = threading.Event()
		conn2_errors: list[Exception] = []
		dlq_eid = f"EV-TOCTOU19-DLQ-{self.tag}"

		def _conn2_dead_letter_b() -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				if not snapshot_ready.wait(timeout=10):
					raise TimeoutError("Timed out waiting for Conn 1 snapshot")
				with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
					mark_anchor_dead_letter_in_tx(
						"POS Invoice",
						up_name,
						dead_letter_event_id=dlq_eid,
						now=t0 + timedelta(seconds=2),
					)
			except Exception as exc:
				conn2_errors.append(exc)
			finally:
				dlq_committed.set()
				frappe.destroy()

		t2 = threading.Thread(target=_conn2_dead_letter_b)
		t2.start()

		# Test-only SQL instrumentation on Conn 1 (zero production hooks)
		recorded_ops: list[tuple[str, str | None]] = []
		paused_once = False
		orig_sql = frappe.db.sql

		def _instrumented_sql(query: str, values: Any = (), *args: Any, **kwargs: Any) -> Any:
			nonlocal paused_once
			q_upper = " ".join(str(query).split()).upper()
			key_arg = values[0] if isinstance(values, (tuple, list)) and values else None
			if "JK_SYNC_DEP_ANCHOR" in q_upper:
				if "FOR UPDATE" in q_upper:
					recorded_ops.append(("L7_FOR_UPDATE", key_arg))
				elif "LOCK IN SHARE MODE" in q_upper:
					recorded_ops.append(("L7_SHARE", key_arg))
				elif "INSERT IGNORE INTO" in q_upper:
					recorded_ops.append(("L7_INSERT_IGNORE", key_arg))
				elif "UPDATE `JK_SYNC_DEP_ANCHOR`" in q_upper:
					recorded_ops.append(("L7_UPDATE", values[1] if isinstance(values, (tuple, list)) and len(values) > 1 else None))
			res = orig_sql(query, values, *args, **kwargs)
			if not paused_once and "FROM `JK_SYNC_DEPENDENCY`" in q_upper and "WHERE `EVENT_ID` = %S" in q_upper:
				paused_once = True
				snapshot_ready.set()
				if not dlq_committed.wait(timeout=10):
					raise TimeoutError("Timed out waiting for Conn 2 dead-letter commit")
			return res

		with patch.object(frappe.db, "sql", side_effect=_instrumented_sql):
			ev_res = evaluate_claimed_stage3_dependencies(
				claimed.group_key,
				claimed.event_id,
				worker_id=claimed.worker_id,
				claim_token=claimed.claim_token,
				expected_group_fence_version=claimed.group_fence_version,
				expected_event_fence_version=claimed.event_fence_version,
				now=t0 + timedelta(seconds=3),
			)

		t2.join(timeout=15)
		self.assertEqual(conn2_errors, [])
		self.assertTrue(paused_once)

		# Verify strictly sorted L7 lock acquisition: own_key (A) FOR UPDATE BEFORE up_key (B) SHARE,
		# and ZERO late INSERT IGNORE fallback after L7_SHARE.
		l7_lock_ops = [op for op in recorded_ops if op[0] in ("L7_FOR_UPDATE", "L7_SHARE", "L7_INSERT_IGNORE")]
		self.assertEqual(
			l7_lock_ops,
			[("L7_FOR_UPDATE", own_key), ("L7_SHARE", up_key)],
			msg=f"Unexpected L7 lock sequence: {recorded_ops}",
		)

		# Verify committed state after rollback
		self.assertEqual(ev_res.outcome, "BLOCKED_PERMANENT")
		self.assertEqual(ev_res.new_inbox_status, "BLOCKED_BY_DEPENDENCY")
		self.assertEqual(ev_res.new_group_status, "IDLE")
		self.assertTrue(ev_res.dlq_propagation_enqueued)

		frappe.db.rollback()
		inbox_row = frappe.db.get_value(
			"Branch Sync Inbox",
			eid,
			["status", "resume_status", "locked_by", "claim_token"],
			as_dict=True,
		)
		self.assertEqual(inbox_row["status"], "BLOCKED_BY_DEPENDENCY")
		self.assertEqual(inbox_row["resume_status"], "STAGE2_DONE")
		self.assertIsNone(inbox_row["locked_by"])
		self.assertIsNone(inbox_row["claim_token"])

		own_anchor = frappe.db.sql(
			"SELECT `blocked_by_upstream` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
			(own_key,),
			as_dict=True,
		)
		self.assertEqual(int(own_anchor[0]["blocked_by_upstream"]), 1)
		l10_rows = frappe.db.sql(
			"SELECT `action`, `status` FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = 'POS Invoice' AND `root_docname` = %s",
			(own_name,),
			as_dict=True,
		)
		self.assertTrue(any(r["action"] == "BLOCK" for r in l10_rows))
		self.assertEqual(self._fetch_group_row(gkey)["status"], "IDLE")

	def test_20_l7_toctou_missing_dep_registration_locks_before_l8_and_idempotent(self) -> None:
		"""Deterministic two-connection MariaDB test for register_missing_stage3_dependency_and_defer():
		- Own key A < upstream key B (and A absent initially to exercise safe sorted creation).
		- Conn 1 establishes REPEATABLE-READ snapshot, pauses before L7 locking, Conn 2 commits
		  B's permanent dead-letter, Conn 1 resumes.
		- Proves ALL L7 locks (A FOR UPDATE, B SHARE) execute strictly BEFORE L8 INSERT IGNORE,
		  nested evaluator acquires ZERO L7 locks after L8, repeated registration is idempotent,
		  and stale fences are rejected.
		"""
		wh = self._create_disposable_warehouse("TOCTOU20")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		own_name = f"ACC-PSINV-A20-{self.tag}"
		up_name = f"ACC-PSINV-B20-{self.tag}"
		own_key = make_anchor_doc_key("POS Invoice", own_name)
		up_key = make_anchor_doc_key("POS Invoice", up_name)
		self.assertLess(own_key, up_key)
		self._created_anchor_keys.extend([own_key, up_key])
		self._created_dlq_roots.extend([("POS Invoice", own_name), ("POS Invoice", up_name)])

		t0 = datetime(2026, 10, 20, 12, 0, 0)
		# Seed only B as healthy; leave A absent to verify sorted creation + X-lock before B & before L8
		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_dep_anchor` (
				`doc_key`, `stage2_done`, `processed`,
				`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
			)
			VALUES (%s, 1, 0, NULL, 0, %s)
			""",
			(up_key, t0),
		)
		eid = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			source_doctype="POS Invoice",
			source_docname=own_name,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		claimed = claim_next_stage3_event(
			worker_id=f"s3-toctou20-{self.tag}",
			now=t0 + timedelta(seconds=1),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(claimed)

		site = frappe.local.site
		sites_path = frappe.local.sites_path
		snapshot_ready = threading.Event()
		dlq_committed = threading.Event()
		conn2_errors: list[Exception] = []
		dlq_eid = f"EV-TOCTOU20-DLQ-{self.tag}"

		def _conn2_dead_letter_b() -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				if not snapshot_ready.wait(timeout=10):
					raise TimeoutError("Timed out waiting for Conn 1 snapshot")
				with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
					mark_anchor_dead_letter_in_tx(
						"POS Invoice",
						up_name,
						dead_letter_event_id=dlq_eid,
						now=t0 + timedelta(seconds=2),
					)
			except Exception as exc:
				conn2_errors.append(exc)
			finally:
				dlq_committed.set()
				frappe.destroy()

		t2 = threading.Thread(target=_conn2_dead_letter_b)
		t2.start()

		recorded_ops: list[tuple[str, str | None]] = []
		paused_once = False
		orig_sql = frappe.db.sql

		def _instrumented_sql(query: str, values: Any = (), *args: Any, **kwargs: Any) -> Any:
			nonlocal paused_once
			q_upper = " ".join(str(query).split()).upper()
			key_arg = values[0] if isinstance(values, (tuple, list)) and values else None
			if "JK_SYNC_DEP_ANCHOR" in q_upper:
				if "FOR UPDATE" in q_upper:
					recorded_ops.append(("L7_FOR_UPDATE", key_arg))
				elif "LOCK IN SHARE MODE" in q_upper:
					recorded_ops.append(("L7_SHARE", key_arg))
				elif "INSERT IGNORE INTO" in q_upper:
					recorded_ops.append(("L7_INSERT_IGNORE", key_arg))
				elif "UPDATE `JK_SYNC_DEP_ANCHOR`" in q_upper:
					recorded_ops.append(("L7_UPDATE_OWN", values[1] if isinstance(values, (tuple, list)) and len(values) > 1 else None))
			elif "INSERT IGNORE INTO `JK_SYNC_DEPENDENCY`" in q_upper:
				recorded_ops.append(("L8_INSERT_IGNORE", key_arg))

			res = orig_sql(query, values, *args, **kwargs)
			if not paused_once and "FROM `JK_SYNC_DEPENDENCY`" in q_upper and "WHERE `EVENT_ID` = %S" in q_upper:
				paused_once = True
				snapshot_ready.set()
				if not dlq_committed.wait(timeout=10):
					raise TimeoutError("Timed out waiting for Conn 2 dead-letter commit")
			return res

		with patch.object(frappe.db, "sql", side_effect=_instrumented_sql):
			reg_res = register_missing_stage3_dependency_and_defer(
				claimed.group_key,
				claimed.event_id,
				worker_id=claimed.worker_id,
				claim_token=claimed.claim_token,
				expected_group_fence_version=claimed.group_fence_version,
				expected_event_fence_version=claimed.event_fence_version,
				depends_on_doctype="POS Invoice",
				depends_on_name=up_name,
				required_stage="PROCESSED",
				now=t0 + timedelta(seconds=3),
			)

		t2.join(timeout=15)
		self.assertEqual(conn2_errors, [])
		self.assertTrue(paused_once)

		# Verify strict ordering: all L7 locks (A before B) occur strictly BEFORE L8_INSERT_IGNORE,
		# and ZERO L7_FOR_UPDATE / L7_SHARE / L7_INSERT_IGNORE occur AFTER L8_INSERT_IGNORE.
		l8_idx = [i for i, op in enumerate(recorded_ops) if op[0] == "L8_INSERT_IGNORE"]
		self.assertEqual(len(l8_idx), 1, msg=f"Expected one L8 insert, got {recorded_ops}")
		l8_pos = l8_idx[0]
		before_l8 = recorded_ops[:l8_pos]
		after_l8 = recorded_ops[l8_pos + 1 :]

		self.assertEqual(
			before_l8,
			[
				("L7_FOR_UPDATE", own_key),
				("L7_INSERT_IGNORE", own_key),
				("L7_FOR_UPDATE", own_key),
				("L7_SHARE", up_key),
			],
			msg=f"L7 locks before L8 must be strictly sorted A then B: {before_l8}",
		)
		self.assertFalse(
			any(op[0] in ("L7_FOR_UPDATE", "L7_SHARE", "L7_INSERT_IGNORE") for op in after_l8),
			msg=f"Nested evaluator MUST NOT acquire any new L7 lock after L8: {after_l8}",
		)

		self.assertEqual(reg_res.outcome, "BLOCKED_PERMANENT")
		self.assertEqual(reg_res.new_inbox_status, "BLOCKED_BY_DEPENDENCY")
		self.assertEqual(reg_res.new_group_status, "IDLE")
		self.assertTrue(reg_res.dlq_propagation_enqueued)

		frappe.db.rollback()
		self.assertEqual(
			frappe.db.get_value("Branch Sync Inbox", eid, "status"),
			"BLOCKED_BY_DEPENDENCY",
		)
		self.assertEqual(
			frappe.db.get_value("Branch Sync Inbox", eid, "resume_status"),
			"STAGE2_DONE",
		)
		self.assertEqual(
			int(
				frappe.db.sql(
					"SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s AND `depends_on_name` = %s",
					(eid, up_name),
				)[0][0]
			),
			1,
		)

		# Verify repeated registration of the same missing dependency is idempotent AND stale fence is rejected
		orig_healthy = f"ACC-PSINV-H20-{self.tag}"
		ret_idemp = f"ACC-PSINV-R20-{self.tag}"
		self._created_anchor_keys.extend(
			[
				make_anchor_doc_key("POS Invoice", orig_healthy),
				make_anchor_doc_key("POS Invoice", ret_idemp),
			]
		)
		eid2 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="STAGE2_DONE",
			source_doctype="POS Invoice",
			source_docname=ret_idemp,
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
		)
		frappe.db.commit()

		c2 = claim_next_stage3_event(
			worker_id=f"s3-idemp20-1-{self.tag}",
			now=t0 + timedelta(seconds=10),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c2)
		r1 = register_missing_stage3_dependency_and_defer(
			c2.group_key,
			c2.event_id,
			worker_id=c2.worker_id,
			claim_token=c2.claim_token,
			expected_group_fence_version=c2.group_fence_version,
			expected_event_fence_version=c2.event_fence_version,
			depends_on_doctype="POS Invoice",
			depends_on_name=orig_healthy,
			required_stage="PROCESSED",
			now=t0 + timedelta(seconds=11),
		)
		self.assertEqual(r1.outcome, "DEFERRED_UNMET")

		# Stale claim from c2 MUST be rejected cleanly
		with self.assertRaises(FencingLostError):
			register_missing_stage3_dependency_and_defer(
				c2.group_key,
				c2.event_id,
				worker_id=c2.worker_id,
				claim_token=c2.claim_token,
				expected_group_fence_version=c2.group_fence_version,
				expected_event_fence_version=c2.event_fence_version,
				depends_on_doctype="POS Invoice",
				depends_on_name=orig_healthy,
				required_stage="PROCESSED",
				now=t0 + timedelta(seconds=12),
			)

		# Simulate re-claim and duplicate registration of the exact same edge -> idempotent (still 1 edge)
		frappe.db.sql("UPDATE `tabBranch Sync Inbox` SET `unmet_stage3_deps` = 0 WHERE `name` = %s", (eid2,))
		frappe.db.commit()
		c3 = claim_next_stage3_event(
			worker_id=f"s3-idemp20-2-{self.tag}",
			now=t0 + timedelta(seconds=13),
			group_keys=[gkey],
			recover_missing_lanes=False,
		)
		self.assertIsNotNone(c3)
		r2 = register_missing_stage3_dependency_and_defer(
			c3.group_key,
			c3.event_id,
			worker_id=c3.worker_id,
			claim_token=c3.claim_token,
			expected_group_fence_version=c3.group_fence_version,
			expected_event_fence_version=c3.event_fence_version,
			depends_on_doctype="POS Invoice",
			depends_on_name=orig_healthy,
			required_stage="PROCESSED",
			now=t0 + timedelta(seconds=14),
		)
		self.assertEqual(r2.outcome, "DEFERRED_UNMET")
		self.assertEqual(r2.unmet_stage3_deps, 1)
		frappe.db.rollback()
		edge_cnt = int(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s AND `depends_on_name` = %s",
				(eid2, orig_healthy),
			)[0][0]
		)
		self.assertEqual(edge_cnt, 1)

	# -----------------------------------------------------------------------
	# Two-Stage PK Claiming Concurrency, Pagination & Revalidation Tests
	# -----------------------------------------------------------------------

	def test_21_repeated_concurrent_claims_across_two_different_warehouse_lanes_zero_deadlocks(
		self,
	) -> None:
		"""Prove repeated concurrent claims on two adjacent brand-new warehouse lanes
		never trigger InnoDB Error 1213 gap-lock deadlocks on idx_inbox_s3_claim.
		"""
		wh_a = self._create_disposable_warehouse("NODL21A")
		wh_b = self._create_disposable_warehouse("NODL21B")
		gkey_a = make_stage3_group_key(wh_a, self.branch_1)
		gkey_b = make_stage3_group_key(wh_b, self.branch_2)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey_a, authoritative_warehouse=wh_a)
		ensure_stage3_group_row(group_key=gkey_b, authoritative_warehouse=wh_b)

		rounds = 6
		for i in range(1, rounds + 1):
			self._insert_inbox_row(
				branch_id=self.branch_1,
				branch_seq_id=i,
				status="STAGE2_DONE",
				authoritative_warehouse=wh_a,
				stage3_group_key=gkey_a,
				posting_datetime=datetime(2026, 10, 20, 9, i, 0),
			)
			self._insert_inbox_row(
				branch_id=self.branch_2,
				branch_seq_id=i,
				status="STAGE2_DONE",
				authoritative_warehouse=wh_b,
				stage3_group_key=gkey_b,
				posting_datetime=datetime(2026, 10, 20, 9, i, 0),
			)
		frappe.db.commit()

		site = frappe.local.site
		sites_path = frappe.local.sites_path
		t0 = datetime(2026, 10, 20, 12, 0, 0)

		for r_idx in range(rounds):
			barrier = threading.Barrier(2)
			claimed_pair: list[Any] = []
			errors: list[str] = []
			lock = threading.Lock()

			def _claimer(gkey: str, label: str) -> None:
				frappe.init(site=site, sites_path=sites_path)
				frappe.connect()
				try:
					barrier.wait(timeout=10)
					c = claim_next_stage3_event(
						worker_id=f"s3-nodl21-{r_idx}-{label}-{self.tag}",
						now=t0 + timedelta(seconds=r_idx * 5),
						group_keys=[gkey],
						recover_missing_lanes=False,
					)
					with lock:
						claimed_pair.append(c)
				except Exception:
					import traceback

					with lock:
						errors.append(traceback.format_exc())
				finally:
					frappe.destroy()

			t1 = threading.Thread(target=_claimer, args=(gkey_a, "A"))
			t2 = threading.Thread(target=_claimer, args=(gkey_b, "B"))
			t1.start()
			t2.start()
			t1.join(timeout=20)
			t2.join(timeout=20)

			self.assertEqual(errors, [], msg=f"Round {r_idx} hit error/deadlock: {errors}")
			self.assertEqual(len([c for c in claimed_pair if c is not None]), 2)

			# Release both lanes cleanly (marking events PROCESSED) for the next round
			for c in claimed_pair:
				with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
					lock_and_verify_stage3_claim_in_tx(
						c.group_key,
						c.event_id,
						worker_id=c.worker_id,
						claim_token=c.claim_token,
						expected_group_fence_version=c.group_fence_version,
						expected_event_fence_version=c.event_fence_version,
						now=t0 + timedelta(seconds=r_idx * 5 + 1),
					)
					fenced_update_stage3_claim_in_tx(
						c.group_key,
						c.event_id,
						worker_id=c.worker_id,
						claim_token=c.claim_token,
						expected_group_fence_version=c.group_fence_version,
						expected_event_fence_version=c.event_fence_version,
						event_updates={"status": "PROCESSED", "processed_at": t0 + timedelta(seconds=r_idx * 5 + 1)},
						release_group=True,
						now=t0 + timedelta(seconds=r_idx * 5 + 1),
					)

	def test_22_pk_claim_skips_locked_candidates_and_advances_beyond_initial_page(self) -> None:
		"""Create 18 chronological candidates (> STAGE3_CLAIM_CANDIDATE_PAGE_SIZE=16); lock the
		first 17 rows FOR UPDATE on Conn 2; verify Conn 1 skips all 17 locked rows across pages
		and claims candidate #18 cleanly without blocking or failing.
		"""
		wh = self._create_disposable_warehouse("PAGE22")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		eids: list[str] = []
		for i in range(1, 19):
			eid = self._insert_inbox_row(
				branch_id=self.branch_1,
				branch_seq_id=i,
				status="STAGE2_DONE",
				authoritative_warehouse=wh,
				stage3_group_key=gkey,
				posting_datetime=datetime(2026, 10, 20, 9, i, 0),
			)
			eids.append(eid)
		frappe.db.commit()

		locked_subset = tuple(eids[:17])
		target_18 = eids[17]

		site = frappe.local.site
		sites_path = frappe.local.sites_path
		locks_held = threading.Event()
		release_locks = threading.Event()
		holder_errors: list[Exception] = []

		def _conn2_hold_first_17() -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				frappe.db.rollback()
				frappe.db.sql(
					"SELECT `name` FROM `tabBranch Sync Inbox` WHERE `name` IN %s ORDER BY `name` ASC FOR UPDATE",
					(locked_subset,),
				)
				locks_held.set()
				release_locks.wait(timeout=15)
				frappe.db.rollback()
			except Exception as exc:
				holder_errors.append(exc)
				locks_held.set()
			finally:
				frappe.destroy()

		t2 = threading.Thread(target=_conn2_hold_first_17)
		t2.start()
		try:
			self.assertTrue(locks_held.wait(timeout=10))
			claimed = claim_next_stage3_event(
				worker_id=f"s3-page22-{self.tag}",
				now=datetime(2026, 10, 20, 12, 0, 0),
				group_keys=[gkey],
				recover_missing_lanes=False,
			)
		finally:
			release_locks.set()
			t2.join(timeout=15)

		self.assertEqual(holder_errors, [])
		self.assertIsNotNone(claimed)
		self.assertEqual(claimed.event_id, target_18)
		self.assertEqual(claimed.group_key, gkey)

	def test_23_pk_claim_revalidates_stale_candidate_modified_after_snapshot(self) -> None:
		"""Conn 1 discovers candidate #1 and #2 in its REPEATABLE-READ snapshot, then pauses before
		point-PK locking; Conn 2 transitions candidate #1 to BLOCKED_BY_DEPENDENCY and commits;
		Conn 1 resumes, revalidates candidate #1 against the locked live row, skips it, and claims #2.
		"""
		wh = self._create_disposable_warehouse("STALE23")
		gkey = make_stage3_group_key(wh, self.branch_1)
		frappe.db.commit()
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=wh)

		e1 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 9, 0, 0),
		)
		e2 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="STAGE2_DONE",
			authoritative_warehouse=wh,
			stage3_group_key=gkey,
			posting_datetime=datetime(2026, 10, 20, 10, 0, 0),
		)
		frappe.db.commit()

		site = frappe.local.site
		sites_path = frappe.local.sites_path
		discovery_done = threading.Event()
		e1_blocked = threading.Event()
		conn2_errors: list[Exception] = []

		def _conn2_block_e1() -> None:
			frappe.init(site=site, sites_path=sites_path)
			frappe.connect()
			try:
				if not discovery_done.wait(timeout=10):
					raise TimeoutError("Timed out waiting for Conn 1 candidate discovery")
				frappe.db.sql(
					"""
					UPDATE `tabBranch Sync Inbox`
					SET `status` = 'BLOCKED_BY_DEPENDENCY', `fence_version` = `fence_version` + 1
					WHERE `name` = %s
					""",
					(e1,),
				)
				frappe.db.commit()
			except Exception as exc:
				conn2_errors.append(exc)
			finally:
				e1_blocked.set()
				frappe.destroy()

		t2 = threading.Thread(target=_conn2_block_e1)
		t2.start()

		paused_once = False
		orig_sql = frappe.db.sql

		def _instrumented_sql(query: str, values: Any = (), *args: Any, **kwargs: Any) -> Any:
			nonlocal paused_once
			res = orig_sql(query, values, *args, **kwargs)
			q_upper = " ".join(str(query).split()).upper()
			if not paused_once and "SELECT `NAME` FROM `TABBRANCH SYNC INBOX`" in q_upper and "OFFSET %S" in q_upper:
				paused_once = True
				discovery_done.set()
				if not e1_blocked.wait(timeout=10):
					raise TimeoutError("Timed out waiting for Conn 2 to block e1")
			return res

		with patch.object(frappe.db, "sql", side_effect=_instrumented_sql):
			claimed = claim_next_stage3_event(
				worker_id=f"s3-stale23-{self.tag}",
				now=datetime(2026, 10, 20, 12, 0, 0),
				group_keys=[gkey],
				recover_missing_lanes=False,
			)

		t2.join(timeout=15)
		self.assertEqual(conn2_errors, [])
		self.assertTrue(paused_once)
		self.assertIsNotNone(claimed)
		self.assertEqual(claimed.event_id, e2)

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e1, "status"), "BLOCKED_BY_DEPENDENCY")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e2, "status"), "STAGE3_PROCESSING")

	# -----------------------------------------------------------------------
	# Test 24 (Phase F Part B — U13): Hardened Stage 3 claim UPDATE (USE INDEX PRIMARY)
	# allows concurrent Stage 1 INSERT and A2 Stage 2 claim on the same branch while open
	# -----------------------------------------------------------------------
	def test_24_phase_f_u13_stage3_claim_uses_primary_and_allows_concurrent_insert_and_a2_claim(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 10, 20, 14, 0, 0)

		gkey = make_stage3_group_key(None, self.branch_1)
		self._created_group_keys.append(gkey)
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=None, branch_id=self.branch_1)

		e_s3 = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE2_DONE",
			source_doctype="POS Opening Entry",
			source_docname=f"POE-U13-{self.tag}-1",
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
			source_docname=f"PINV-U13-{self.tag}-2",
			authoritative_warehouse=None,
			stage3_group_key=None,
			warehouses_verified=0,
			posting_datetime=t0,
		)
		e_s1_new = f"EVT-S3-{self.tag}-U13-S1"
		self._created_inbox_ids.append(e_s1_new)
		frappe.db.commit()

		u13_tx_open = threading.Event()
		s1_done = threading.Event()
		a2_done = threading.Event()
		captured_u13_sql: list[str] = []
		s3_claim_holder: list[Any] = []
		s2_claim_holder: list[Any] = []
		s1_committed_at: list[float] = []
		a2_committed_at: list[float] = []
		u13_committed_at: list[float] = []
		errors: list[tuple[str, BaseException]] = []

		w_s2 = make_stage2_worker_id(f"s3-u13-a2-{self.tag}")
		self._created_worker_ids.append(w_s2)

		def _conn1_s3_claim_held_open() -> None:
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
							captured_u13_sql.append(q_norm)
							u13_tx_open.set()
							self.assertTrue(s1_done.wait(timeout=15), "Stage 1 INSERT blocked while U13 tx was open!")
							self.assertTrue(a2_done.wait(timeout=15), "A2 claim blocked while U13 tx was open!")
					return res

				with patch.object(frappe.local.db, "sql", side_effect=_spy):
					c = claim_next_stage3_event(
						worker_id=f"s3-u13-{self.tag}",
						lease_ttl_seconds=120,
						now=t0,
						group_keys=[gkey],
						recover_missing_lanes=False,
					)
				u13_committed_at.append(time.monotonic())
				s3_claim_holder.append(c)
			except BaseException as exc:
				u13_tx_open.set()
				errors.append(("conn1_u13", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _conn2_stage1_insert() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(u13_tx_open.wait(timeout=15))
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
							'{"doc":{"name":"phf_u13_s1"}}'
						)
						""",
						(e_s1_new, t0, t0, e_s1_new, self.branch_1, f"hash-{e_s1_new}", f"PINV-U13-{self.tag}-3", self.cashier_1),
					)
				s1_committed_at.append(time.monotonic())
				s1_done.set()
			except BaseException as exc:
				s1_done.set()
				errors.append(("conn2_stage1", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _conn3_a2_claim() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(u13_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				b = claim_next_stage2_batch(
					worker_id=w_s2,
					batch_size=1,
					lease_ttl_seconds=60,
					now=t0,
					purge_expired_leases=False,
					branch_ids=[self.branch_1],
				)
				s2_claim_holder.append(b)
				a2_committed_at.append(time.monotonic())
				a2_done.set()
			except BaseException as exc:
				a2_done.set()
				errors.append(("conn3_a2", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		try:
			t1 = threading.Thread(target=_conn1_s3_claim_held_open)
			t2 = threading.Thread(target=_conn2_stage1_insert)
			t3 = threading.Thread(target=_conn3_a2_claim)
			t1.start()
			t2.start()
			t3.start()
			t1.join(timeout=30)
			t2.join(timeout=30)
			t3.join(timeout=30)

			self.assertEqual(errors, [], f"Concurrent open-U13 errors: {errors}")
			self.assertEqual(len(s3_claim_holder), 1)
			self.assertIsNotNone(s3_claim_holder[0])
			self.assertEqual(s3_claim_holder[0].event_id, e_s3)
			self.assertEqual(len(s2_claim_holder), 1)
			self.assertIsNotNone(s2_claim_holder[0])
			self.assertEqual([e.event_id for e in s2_claim_holder[0].events], [e_s2_ready])
			self.assertLess(s1_committed_at[0], u13_committed_at[0])
			self.assertLess(a2_committed_at[0], u13_committed_at[0])

			self.assertEqual(len(captured_u13_sql), 1)
			u13_q = captured_u13_sql[0]
			self.assertIn("UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)", u13_q)
			self.assertIn("WHERE `name` = %s", u13_q)
			self.assertIn("AND `stage3_group_key` = %s", u13_q)
			self.assertIn("AND `status` IN ('STAGE2_DONE', 'STAGE3_RETRY_WAIT')", u13_q)
			self.assertIn("AND `warehouses_verified` = 1", u13_q)
			self.assertIn("AND `unmet_stage3_deps` = 0", u13_q)
			self.assertIn("AND `fence_version` = %s", u13_q)
		finally:
			if s2_claim_holder and s2_claim_holder[0] is not None:
				release_stage2_worker_lease(w_s2, s2_claim_holder[0].claim_token)
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` = %s", (w_s2,))
			frappe.db.commit()

	# -----------------------------------------------------------------------
	# Test 25 (Phase F Part C + U18): Stage 3 Pass 2 orphan recovery non-locking discovery,
	# point-PK locking, open-tx concurrency (Stage 1 INSERT + A2 claim), and lease-renewal race
	# -----------------------------------------------------------------------
	def test_25_phase_f_stage3_pass2_recovery_open_tx_concurrency_and_renewal_race(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 10, 20, 14, 15, 0)
		t_exp = t0 + timedelta(seconds=30)

		gkey = make_stage3_group_key(None, self.branch_1)
		self._created_group_keys.append(gkey)
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=None, branch_id=self.branch_1)

		e_orphan = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=1,
			status="STAGE3_PROCESSING",
			source_doctype="POS Opening Entry",
			source_docname=f"POE-P2-{self.tag}-1",
			authoritative_warehouse=None,
			stage3_group_key=gkey,
			warehouses_verified=1,
			posting_datetime=t0,
		)
		frappe.db.sql(
			"""
			UPDATE `tabBranch Sync Inbox`
			SET `locked_by` = 's3-crashed', `claim_token` = 'tok-orphan-1',
				`locked_at` = %s, `lease_expires_at` = %s, `fence_version` = 2
			WHERE `name` = %s
			""",
			(t0, t0 + timedelta(seconds=10), e_orphan),
		)
		e_s2_ready = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=2,
			status="RECEIVED",
			source_doctype="POS Invoice",
			source_docname=f"PINV-P2-{self.tag}-2",
			authoritative_warehouse=None,
			stage3_group_key=None,
			warehouses_verified=0,
			posting_datetime=t0,
		)
		e_s1_new = f"EVT-S3-{self.tag}-P2-S1"
		self._created_inbox_ids.append(e_s1_new)
		frappe.db.commit()

		p2_tx_open = threading.Event()
		s1_done = threading.Event()
		a2_done = threading.Event()
		captured_sql: list[str] = []
		rec_holder: list[Any] = []
		s2_claim_holder: list[Any] = []
		s1_committed_at: list[float] = []
		a2_committed_at: list[float] = []
		p2_committed_at: list[float] = []
		errors: list[tuple[str, BaseException]] = []

		w_s2 = make_stage2_worker_id(f"s3-p2-a2-{self.tag}")
		self._created_worker_ids.append(w_s2)

		def _conn1_p2_recovery_held_open() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				real_sql = frappe.local.db.sql

				def _spy(*args, **kwargs):
					q = args[0] if args else kwargs.get("query", "")
					res = real_sql(*args, **kwargs)
					if isinstance(q, str) and "`tabBranch Sync Inbox`" in q:
						q_norm = " ".join(q.split())
						captured_sql.append(q_norm)
						if q_norm.startswith("UPDATE `tabBranch Sync Inbox`"):
							p2_tx_open.set()
							self.assertTrue(s1_done.wait(timeout=15), "Stage 1 INSERT blocked during Stage 3 Pass 2 recovery!")
							self.assertTrue(a2_done.wait(timeout=15), "A2 claim blocked during Stage 3 Pass 2 recovery!")
					return res

				with patch.object(frappe.local.db, "sql", side_effect=_spy):
					r = recover_expired_stage3_leases(now=t_exp, max_retries=5, group_keys=[gkey], branch_ids=[self.branch_1])
				p2_committed_at.append(time.monotonic())
				rec_holder.append(r)
			except BaseException as exc:
				p2_tx_open.set()
				errors.append(("conn1_p2", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _conn2_stage1_insert() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(p2_tx_open.wait(timeout=15))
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
							'{"doc":{"name":"phf_p2_s1"}}'
						)
						""",
						(e_s1_new, t_exp, t_exp, e_s1_new, self.branch_1, f"hash-{e_s1_new}", f"PINV-P2-{self.tag}-3", self.cashier_1),
					)
				s1_committed_at.append(time.monotonic())
				s1_done.set()
			except BaseException as exc:
				s1_done.set()
				errors.append(("conn2_stage1", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _conn3_a2_claim() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(p2_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				b = claim_next_stage2_batch(
					worker_id=w_s2,
					batch_size=1,
					lease_ttl_seconds=60,
					now=t_exp,
					purge_expired_leases=False,
					branch_ids=[self.branch_1],
				)
				s2_claim_holder.append(b)
				a2_committed_at.append(time.monotonic())
				a2_done.set()
			except BaseException as exc:
				a2_done.set()
				errors.append(("conn3_a2", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		try:
			t1 = threading.Thread(target=_conn1_p2_recovery_held_open)
			t2 = threading.Thread(target=_conn2_stage1_insert)
			t3 = threading.Thread(target=_conn3_a2_claim)
			t1.start()
			t2.start()
			t3.start()
			t1.join(timeout=30)
			t2.join(timeout=30)
			t3.join(timeout=30)

			self.assertEqual(errors, [], f"Concurrent Stage 3 Pass 2 errors: {errors}")
			self.assertEqual(len(rec_holder), 1)
			self.assertEqual([r["event_id"] for r in rec_holder[0].orphan_events_recovered], [e_orphan])
			self.assertLess(s1_committed_at[0], p2_committed_at[0])
			self.assertLess(a2_committed_at[0], p2_committed_at[0])

			disc_sql = [q for q in captured_sql if q.startswith("SELECT ") and "FOR UPDATE" not in q and "LOCK IN SHARE MODE" not in q]
			lock_sql = [q for q in captured_sql if q.startswith("SELECT ") and ("FOR UPDATE" in q or "LOCK IN SHARE MODE" in q)]
			upd_sql = [q for q in captured_sql if q.startswith("UPDATE ")]

			self.assertGreaterEqual(len(disc_sql), 1)
			for q in disc_sql:
				self.assertNotIn("OFFSET", q)
				self.assertNotIn("FOR UPDATE", q)
			self.assertEqual(len(lock_sql), 1)
			self.assertIn("WHERE `name` = %s FOR UPDATE SKIP LOCKED", lock_sql[0])
			self.assertEqual(len(upd_sql), 1)
			self.assertIn("UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)", upd_sql[0])
			self.assertIn("AND `fence_version` = %s", upd_sql[0])
			self.assertIn("AND `lease_expires_at` IS NOT NULL", upd_sql[0])
			self.assertIn("AND `lease_expires_at` <= %s", upd_sql[0])
		finally:
			if s2_claim_holder and s2_claim_holder[0] is not None:
				release_stage2_worker_lease(w_s2, s2_claim_holder[0].claim_token)
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` = %s", (w_s2,))
			frappe.db.commit()

		# Subcase B: Concurrent lease renewal between Pass 2 discovery and point-PK lock -> renewed row skipped safely
		e_renew = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=4,
			status="STAGE3_PROCESSING",
			source_doctype="POS Opening Entry",
			source_docname=f"POE-P2R-{self.tag}-4",
			authoritative_warehouse=None,
			stage3_group_key=gkey,
			warehouses_verified=1,
			posting_datetime=t0,
		)
		e_still_exp = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=5,
			status="STAGE3_PROCESSING",
			source_doctype="POS Opening Entry",
			source_docname=f"POE-P2R-{self.tag}-5",
			authoritative_warehouse=None,
			stage3_group_key=gkey,
			warehouses_verified=1,
			posting_datetime=t0,
		)
		for eid in (e_renew, e_still_exp):
			frappe.db.sql(
				"""
				UPDATE `tabBranch Sync Inbox`
				SET `locked_by` = 's3-live', `claim_token` = 'tok-live',
					`locked_at` = %s, `lease_expires_at` = %s, `fence_version` = 2
				WHERE `name` = %s
				""",
				(t0, t0 + timedelta(seconds=10), eid),
			)
		frappe.db.commit()

		disc_done = threading.Event()
		renew_done = threading.Event()
		renew_errors: list[BaseException] = []

		def _conn_renew() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(disc_done.wait(timeout=15))
				frappe.db.sql(
					"""
					UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)
					SET `lease_expires_at` = %s, `fence_version` = `fence_version` + 1
					WHERE `name` = %s
					""",
					(t_exp + timedelta(seconds=120), e_renew),
				)
				frappe.db.commit()
			except BaseException as exc:
				renew_errors.append(exc)
			finally:
				renew_done.set()
				try:
					frappe.destroy()
				except Exception:
					pass

		t_ren = threading.Thread(target=_conn_renew)
		t_ren.start()

		orig_fetch = _fetch_expired_stage3_orphan_page_in_tx
		paused_once = False

		def _wrapped_fetch(*args, **kwargs):
			nonlocal paused_once
			res = orig_fetch(*args, **kwargs)
			if not paused_once and e_renew in res:
				paused_once = True
				disc_done.set()
				self.assertTrue(renew_done.wait(timeout=15))
			return res

		with patch("jk_sync.sync.stage3._fetch_expired_stage3_orphan_page_in_tx", side_effect=_wrapped_fetch):
			rec_b = recover_expired_stage3_leases(now=t_exp, max_retries=5, group_keys=[gkey], branch_ids=[self.branch_1])

		t_ren.join(timeout=15)
		self.assertEqual(renew_errors, [])
		self.assertTrue(paused_once)
		self.assertEqual([r["event_id"] for r in rec_b.orphan_events_recovered], [e_still_exp])

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_renew, "status"), "STAGE3_PROCESSING")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", e_renew, "fence_version")), 3)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_still_exp, "status"), "STAGE3_RETRY_WAIT")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", e_still_exp, "fence_version")), 3)

	# -----------------------------------------------------------------------
	# Test 26 (Phase F Part C + Part A + U17/U18): Stage 3 Pass 2 multi-page pagination,
	# locked leading non-starvation, scan cap, expiry boundaries, Pass 1 U17 PRIMARY hint,
	# and concurrent Stage 3 recovery workers with DLQ propagation (zero 1213, zero duplicates)
	# -----------------------------------------------------------------------
	def test_26_phase_f_stage3_pass2_pagination_boundaries_u17_and_concurrent_recovery_dlq(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 10, 20, 14, 30, 0)
		t_exp = t0 + timedelta(seconds=30)

		gkey = make_stage3_group_key(None, self.branch_1)
		self._created_group_keys.append(gkey)
		ensure_stage3_group_row(group_key=gkey, authoritative_warehouse=None, branch_id=self.branch_1)

		exp_eids: list[str] = []
		for i in range(1, 6):
			eid = self._insert_inbox_row(
				branch_id=self.branch_1,
				branch_seq_id=i,
				status="STAGE3_PROCESSING",
				source_doctype="POS Opening Entry",
				source_docname=f"POE-P2P-{self.tag}-{i}",
				authoritative_warehouse=None,
				stage3_group_key=gkey,
				warehouses_verified=1,
				posting_datetime=t0,
			)
			exp_ts = t_exp if i == 5 else (t_exp - timedelta(seconds=5))
			frappe.db.sql(
				"""
				UPDATE `tabBranch Sync Inbox`
				SET `locked_by` = 's3-old', `claim_token` = 'tok-old',
					`locked_at` = %s, `lease_expires_at` = %s, `fence_version` = 2
				WHERE `name` = %s
				""",
				(t0, exp_ts, eid),
			)
			exp_eids.append(eid)
		exp_eids.sort()

		e_future = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=6,
			status="STAGE3_PROCESSING",
			source_doctype="POS Opening Entry",
			source_docname=f"POE-P2P-{self.tag}-FUT",
			authoritative_warehouse=None,
			stage3_group_key=gkey,
			warehouses_verified=1,
			posting_datetime=t0,
		)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Inbox` SET `locked_by`='s3-ok', `claim_token`='t', `lease_expires_at`=%s WHERE `name`=%s",
			(t_exp + timedelta(seconds=60), e_future),
		)
		e_null = self._insert_inbox_row(
			branch_id=self.branch_1,
			branch_seq_id=7,
			status="STAGE3_PROCESSING",
			source_doctype="POS Opening Entry",
			source_docname=f"POE-P2P-{self.tag}-NULL",
			authoritative_warehouse=None,
			stage3_group_key=gkey,
			warehouses_verified=1,
			posting_datetime=t0,
		)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Inbox` SET `locked_by`='s3-null', `claim_token`='t', `lease_expires_at`=NULL WHERE `name`=%s",
			(e_null,),
		)
		frappe.db.commit()

		locks_held = threading.Event()
		release_locks = threading.Event()
		lock_errors: list[BaseException] = []

		def _hold_leading_3() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				with strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True):
					for eid in exp_eids[:3]:
						frappe.db.sql("SELECT `name` FROM `tabBranch Sync Inbox` WHERE `name` = %s FOR UPDATE", (eid,))
					locks_held.set()
					release_locks.wait(timeout=15)
			except BaseException as exc:
				locks_held.set()
				lock_errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t_hold = threading.Thread(target=_hold_leading_3)
		t_hold.start()
		try:
			self.assertTrue(locks_held.wait(timeout=15))
			with (
				patch("jk_sync.sync.stage3.STAGE3_RECOVERY_CANDIDATE_PAGE_SIZE", 2),
				patch("jk_sync.sync.stage3.STAGE3_RECOVERY_MAX_SCAN_PAGES", 2),
			):
				rec_capped = recover_expired_stage3_leases(
					now=t_exp, limit=5, max_retries=5, group_keys=[gkey], branch_ids=[self.branch_1]
				)
			self.assertEqual([r["event_id"] for r in rec_capped.orphan_events_recovered], [exp_eids[3]])
		finally:
			release_locks.set()
			t_hold.join(timeout=15)

		self.assertEqual(lock_errors, [])

		with patch("jk_sync.sync.stage3.STAGE3_RECOVERY_CANDIDATE_PAGE_SIZE", 2):
			rec_rest = recover_expired_stage3_leases(
				now=t_exp, limit=10, max_retries=5, group_keys=[gkey], branch_ids=[self.branch_1]
			)
		self.assertEqual([r["event_id"] for r in rec_rest.orphan_events_recovered], exp_eids[:3] + [exp_eids[4]])

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_future, "status"), "STAGE3_PROCESSING")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_null, "status"), "STAGE3_PROCESSING")

		# Subcase B: Pass 1 (U17) SQL verification + concurrent Stage 3 Pass 2 recovery workers with DLQ
		gkey2 = make_stage3_group_key(None, self.branch_2)
		self._created_group_keys.append(gkey2)
		ensure_stage3_group_row(group_key=gkey2, authoritative_warehouse=None, branch_id=self.branch_2)

		e_p1 = self._insert_inbox_row(
			branch_id=self.branch_2,
			branch_seq_id=10,
			status="STAGE2_DONE",
			source_doctype="POS Opening Entry",
			source_docname=f"POE-P1U17-{self.tag}",
			authoritative_warehouse=None,
			stage3_group_key=gkey2,
			warehouses_verified=1,
			posting_datetime=t0,
		)
		frappe.db.commit()
		c_p1 = claim_next_stage3_event(
			worker_id=f"s3-u17-{self.tag}", lease_ttl_seconds=10, now=t0, group_keys=[gkey2], recover_missing_lanes=False
		)
		self.assertIsNotNone(c_p1)
		self.assertEqual(c_p1.event_id, e_p1)

		u17_sql: list[str] = []
		real_sql = frappe.local.db.sql

		def _spy_u17(*args, **kwargs):
			q = args[0] if args else kwargs.get("query", "")
			if isinstance(q, str) and "`tabBranch Sync Inbox`" in q:
				qn = " ".join(q.split())
				if qn.startswith("UPDATE `tabBranch Sync Inbox`"):
					u17_sql.append(qn)
			return real_sql(*args, **kwargs)

		with patch.object(frappe.local.db, "sql", side_effect=_spy_u17):
			rec_p1 = recover_expired_stage3_leases(now=t_exp, max_retries=5, group_keys=[gkey2], branch_ids=[self.branch_2])
		self.assertEqual([r["event_id"] for r in rec_p1.recovered_events], [e_p1])
		self.assertEqual(len(u17_sql), 1)
		self.assertIn("UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)", u17_sql[0])
		self.assertIn("WHERE `name` = %s AND `status` = 'STAGE3_PROCESSING' AND `fence_version` = %s", u17_sql[0])

		conc_eids: list[str] = []
		dlq_docs: list[str] = []
		for i in range(1, 7):
			dn = f"POE-P2C-{self.tag}-{i}"
			rc = 4 if i >= 4 else 1
			if i >= 4:
				dlq_docs.append(dn)
				self._created_anchor_keys.append(make_anchor_doc_key("POS Opening Entry", dn))
				self._created_dlq_roots.append(("POS Opening Entry", dn))
			eid = self._insert_inbox_row(
				branch_id=self.branch_2,
				branch_seq_id=i,
				status="STAGE3_PROCESSING",
				source_doctype="POS Opening Entry",
				source_docname=dn,
				authoritative_warehouse=None,
				stage3_group_key=gkey2,
				warehouses_verified=1,
				posting_datetime=t0,
				retry_count=rc,
			)
			frappe.db.sql(
				"UPDATE `tabBranch Sync Inbox` SET `locked_by`='s3-dead', `claim_token`='t', `lease_expires_at`=%s, `fence_version`=2 WHERE `name`=%s",
				(t_exp - timedelta(seconds=5), eid),
			)
			conc_eids.append(eid)
		frappe.db.commit()

		barrier = threading.Barrier(2)
		conc_results: list[list[dict]] = [[], []]
		conc_errors: list[tuple[int, BaseException]] = []

		def _conc_s3_recover(slot: int) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				res = recover_expired_stage3_leases(
					now=t_exp, max_retries=5, group_keys=[gkey2], branch_ids=[self.branch_2]
				)
				conc_results[slot] = list(res.orphan_events_recovered)
			except BaseException as exc:
				conc_errors.append((slot, exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		tw1 = threading.Thread(target=_conc_s3_recover, args=(0,))
		tw2 = threading.Thread(target=_conc_s3_recover, args=(1,))
		tw1.start()
		tw2.start()
		tw1.join(timeout=30)
		tw2.join(timeout=30)

		self.assertEqual(conc_errors, [], f"Concurrent Stage 3 recovery errors: {conc_errors}")
		ids_0 = [r["event_id"] for r in conc_results[0]]
		ids_1 = [r["event_id"] for r in conc_results[1]]
		self.assertEqual(set(ids_0) & set(ids_1), set())
		self.assertEqual(set(ids_0) | set(ids_1), set(conc_eids))

		frappe.db.rollback()
		for dn in dlq_docs:
			self.assertEqual(
				frappe.db.sql(
					"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = 'POS Opening Entry' AND `root_docname` = %s AND `action` = 'BLOCK' AND `status` = 'PENDING'",
					(dn,),
				)[0][0],
				1,
			)




