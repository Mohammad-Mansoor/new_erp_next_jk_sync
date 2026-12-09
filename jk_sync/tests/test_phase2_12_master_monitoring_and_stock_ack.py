"""Phase 2.12 — Cloud-to-Local Stock ACK, Master Audit Log, and Master Dashboards Tests."""

from __future__ import annotations

import hashlib
import hmac
import json
import uuid
from datetime import datetime, timedelta
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import now_datetime

from jk_sync.api.master import ack_stock_delta as cloud_ack_endpoint
from jk_sync.api.master import get_master_updates
from jk_sync.sync import master_data as md_mod
from jk_sync.sync.master_dashboard_api import (
	get_branch_master_dashboard_data,
	get_cloud_master_dashboard_data,
)
from jk_sync.sync.master_data import (
	process_master_updates,
	reset_failed_cloud_stock_logs,
	retry_local_failed_stock_deltas,
)
from jk_sync.sync.retention import prune_master_sync_logs


def _signed_request(branch_id: str, secret: str | None, payload: dict, sig_override: str | None = None):
	raw = json.dumps(payload).encode("utf-8")
	ts = "1700000000"
	sig = sig_override
	if sig is None and secret:
		canonical = f"{branch_id}{ts}{raw.decode('utf-8')}"
		sig = hmac.new(secret.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
	headers = {
		"X-Branch-ID": branch_id,
		"X-Timestamp": ts,
		"X-Signature": sig or "",
	}
	return type(
		"MockReq",
		(),
		{
			"headers": headers,
			"get_data": staticmethod(lambda: raw),
		},
	)()


class TestPhase212MasterMonitoringAndStockAck(FrappeTestCase):
	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.db.rollback()

		self.tag = uuid.uuid4().hex[:8].upper()
		self._orig_cfg = {
			f: v
			for f, v in frappe.db.sql(
				"SELECT field, value FROM `tabSingles` WHERE doctype = 'Branch Sync Config'"
			)
		}
		self._created_cloud_stock: list[str] = []
		self._created_local_stock: list[str] = []
		self._created_items: list[str] = []
		self._created_pos_profiles: list[str] = []
		self._created_branches: list[str] = []
		self._created_stock_entries: list[str] = []
		self._batch_ids_to_clean: list[str] = []

		# Ensure base company / warehouse / mode of payment / account exist on dev site
		self.company = (
			frappe.db.get_single_value("Global Defaults", "default_company")
			or frappe.db.get_value("Company", {}, "name")
		)
		self.assertTrue(self.company, "Expected at least one Company on development.localhost")
		self.warehouse = frappe.db.get_value(
			"Warehouse", {"company": self.company, "is_group": 0}, "name"
		)
		self.assertTrue(self.warehouse, "Expected at least one leaf Warehouse on development.localhost")
		self.item_group = frappe.db.get_value("Item Group", {"is_group": 0}, "name") or "All Item Groups"
		self.uom = frappe.db.get_value("UOM", {}, "name") or "Nos"
		self.mode_of_payment = frappe.db.get_value("Mode of Payment", {}, "name") or "Cash"

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.local.response = frappe._dict()
		frappe.local.request = None
		try:
			frappe.db.rollback()
		except Exception:
			pass

		for ste_name in self._created_stock_entries:
			try:
				docstatus = frappe.db.get_value("Stock Entry", ste_name, "docstatus")
				if docstatus == 1:
					frappe.get_doc("Stock Entry", ste_name).cancel()
				if frappe.db.exists("Stock Entry", ste_name):
					frappe.delete_doc("Stock Entry", ste_name, force=1, ignore_permissions=True)
			except Exception:
				pass

		for pp_name in self._created_pos_profiles:
			try:
				if frappe.db.exists("POS Profile", pp_name):
					frappe.delete_doc("POS Profile", pp_name, force=1, ignore_permissions=True)
			except Exception:
				pass

		for item_code in self._created_items:
			try:
				frappe.db.sql("DELETE FROM `tabBin` WHERE `item_code` = %s", (item_code,))
				frappe.db.sql("DELETE FROM `tabStock Ledger Entry` WHERE `item_code` = %s", (item_code,))
				frappe.db.sql("DELETE FROM `tabItem Default` WHERE `parent` = %s", (item_code,))
				frappe.db.sql("DELETE FROM `tabItem` WHERE `name` = %s", (item_code,))
			except Exception:
				pass

		if self._created_local_stock:
			ph = ", ".join(["%s"] * len(self._created_local_stock))
			frappe.db.sql(
				f"DELETE FROM `tabLocal Stock Sync Log` WHERE `stock_delta_id` IN ({ph})",
				tuple(self._created_local_stock),
			)
		if self._created_cloud_stock:
			ph = ", ".join(["%s"] * len(self._created_cloud_stock))
			frappe.db.sql(
				f"DELETE FROM `tabCloud Stock Sync Log` WHERE `name` IN ({ph})",
				tuple(self._created_cloud_stock),
			)
		for bid in self._created_branches:
			frappe.db.sql("DELETE FROM `tabCloud Branch Master` WHERE `branch_id` = %s", (bid,))
			frappe.db.sql("DELETE FROM `jk_sync_cloud_master_poll` WHERE `branch_id` = %s", (bid,))
			frappe.db.sql("DELETE FROM `jk_sync_master_apply_log` WHERE `branch_id` = %s", (bid,))
			frappe.db.sql("DELETE FROM `jk_sync_master_poll_log` WHERE `branch_id` = %s", (bid,))
		for batch_id in self._batch_ids_to_clean:
			frappe.db.sql("DELETE FROM `jk_sync_master_apply_log` WHERE `batch_id` = %s", (batch_id,))

		frappe.db.sql("DELETE FROM `jk_sync_master_apply_log` WHERE `reference_name` LIKE %s", (f"%{self.tag}%",))

		for f, v in self._orig_cfg.items():
			frappe.db.set_single_value("Branch Sync Config", f, v, update_modified=False)
		frappe.db.commit()

	def _create_branch(self, suffix: str, secret: str | None = None) -> str:
		branch_id = f"BR-{suffix}-{self.tag}"
		self._created_branches.append(branch_id)
		doc = frappe.get_doc(
			{
				"doctype": "Cloud Branch Master",
				"branch_id": branch_id,
				"branch_name": f"Branch {suffix}",
				"is_active": 1,
				"warehouse": self.warehouse,
				"api_key": f"key-{suffix}-{self.tag}",
				"api_secret": secret or f"sec-{suffix}-{self.tag}",
			}
		)
		doc.insert(ignore_permissions=True)
		frappe.db.commit()
		return branch_id

	def _create_cloud_stock_log(
		self,
		*,
		branch_id: str,
		item_code: str,
		qty_change: float = 4.0,
		sync_status: str = "PENDING",
	) -> str:
		doc = frappe.get_doc(
			{
				"doctype": "Cloud Stock Sync Log",
				"branch_id": branch_id,
				"warehouse": self.warehouse,
				"company": self.company,
				"item_code": item_code,
				"qty_change": qty_change,
				"reference_doctype": "Purchase Receipt",
				"reference_name": f"PR-{self.tag}",
				"is_synced": 0,
				"sync_status": sync_status,
			}
		)
		doc.flags.ignore_links = True
		doc.insert(ignore_permissions=True)
		frappe.db.commit()
		self._created_cloud_stock.append(doc.name)
		self._created_local_stock.append(doc.name)
		return doc.name

	def _make_roundtrip_ack_patch(self, branch_id: str, secret: str | None):
		def _fake_ack(stock_delta_id, status="PROCESSED", error_message=None, stock_entry=None):
			payload = {"stock_delta_id": stock_delta_id, "status": status}
			if error_message:
				payload["error_message"] = error_message
			if stock_entry:
				payload["stock_entry"] = stock_entry
			frappe.local.request = _signed_request(branch_id, secret, payload)
			frappe.local.response = frappe._dict()
			return cloud_ack_endpoint()

		return _fake_ack

	def test_01_get_master_updates_marks_fetched_not_synced_and_records_poll(self) -> None:
		secret = "sec-" + self.tag
		branch_id = self._create_branch("PULL", secret=secret)
		item_code = frappe.db.get_value("Item", {"is_stock_item": 1, "disabled": 0}, "name")
		self.assertTrue(item_code)
		delta_id = self._create_cloud_stock_log(branch_id=branch_id, item_code=item_code, qty_change=2.0)

		frappe.local.request = _signed_request(
			branch_id,
			secret,
			{"last_master_data_sync": "2099-01-01 00:00:00"},
		)
		res = get_master_updates()
		self.assertEqual(res.get("status"), "SUCCESS")
		deltas = [d for d in res.get("stock_deltas", []) if d["name"] == delta_id]
		self.assertEqual(len(deltas), 1)

		row = frappe.db.get_value(
			"Cloud Stock Sync Log",
			delta_id,
			["sync_status", "is_synced", "last_fetched_at"],
			as_dict=True,
		)
		self.assertEqual(row.sync_status, "FETCHED")
		self.assertEqual(int(row.is_synced), 0)
		self.assertIsNotNone(row.last_fetched_at)

		poll = frappe.db.sql(
			"SELECT * FROM `jk_sync_cloud_master_poll` WHERE `branch_id` = %s",
			(branch_id,),
			as_dict=True,
		)
		self.assertEqual(len(poll), 1)
		self.assertEqual(poll[0].last_status, "SUCCESS")
		self.assertGreaterEqual(int(poll[0].stock_deltas_sent), 1)

	def test_02_master_before_stock_nested_children_and_true_ack_roundtrip(self) -> None:
		secret = "sec2-" + self.tag
		branch_id = self._create_branch("OK", secret=secret)
		frappe.db.set_single_value("Branch Sync Config", "branch_id", branch_id, update_modified=False)
		frappe.db.commit()

		new_item_code = f"ITEM-M12-{self.tag}"
		self._created_items.append(new_item_code)
		pp_name = f"POS-PROF-M12-{self.tag}"
		self._created_pos_profiles.append(pp_name)

		delta_id = self._create_cloud_stock_log(
			branch_id=branch_id,
			item_code=new_item_code,
			qty_change=5.0,
		)

		write_off_acct = frappe.db.get_value(
			"Account", {"company": self.company, "is_group": 0, "root_type": "Expense"}, "name"
		) or frappe.db.get_value("Account", {"company": self.company, "is_group": 0}, "name")
		write_off_cc = frappe.db.get_value("Cost Center", {"company": self.company, "is_group": 0}, "name")

		payload = {
			"master_data": {
				"Item": [
					{
						"doctype": "Item",
						"name": new_item_code,
						"item_code": new_item_code,
						"item_name": f"Test Item {self.tag}",
						"item_group": self.item_group,
						"stock_uom": self.uom,
						"is_stock_item": 1,
						"disabled": 0,
					}
				],
				"POS Profile": [
					{
						"doctype": "POS Profile",
						"name": pp_name,
						"pos_profile_name": pp_name,
						"company": self.company,
						"warehouse": self.warehouse,
						"write_off_account": write_off_acct,
						"write_off_cost_center": write_off_cc,
						"payments": [
							{
								"doctype": "POS Payment Method",
								"parentfield": "payments",
								"mode_of_payment": self.mode_of_payment,
								"default": 1,
							}
						],
						"applicable_for_users": [
							{
								"doctype": "POS Profile User",
								"parentfield": "applicable_for_users",
								"user": "Administrator",
								"default": 1,
							}
						],
					}
				],
			},
			"stock_deltas": [
				{
					"name": delta_id,
					"item_code": new_item_code,
					"warehouse": self.warehouse,
					"company": self.company,
					"qty_change": 5.0,
					"reference_doctype": "Purchase Receipt",
					"reference_name": f"PR-{self.tag}",
				}
			],
		}

		with patch.object(md_mod, "ack_stock_delta", side_effect=self._make_roundtrip_ack_patch(branch_id, secret)):
			summary = process_master_updates(payload)

		self.assertEqual(summary["master_applied"], 2)
		self.assertEqual(summary["master_failed"], 0)
		self.assertEqual(summary["stock_processed"], 1)
		self.assertEqual(summary["stock_failed"], 0)

		# Verify nested child tables on POS Profile were saved accurately
		pp_doc = frappe.get_doc("POS Profile", pp_name)
		self.assertEqual(len(pp_doc.payments), 1)
		self.assertEqual(pp_doc.payments[0].mode_of_payment, self.mode_of_payment)
		self.assertEqual(len(pp_doc.applicable_for_users), 1)
		self.assertEqual(pp_doc.applicable_for_users[0].user, "Administrator")

		# Verify Local Stock Sync Log & created Stock Entry
		lssl = frappe.db.get_value(
			"Local Stock Sync Log",
			delta_id,
			["status", "stock_entry", "error_message"],
			as_dict=True,
		)
		self.assertEqual(lssl.status, "PROCESSED")
		self.assertTrue(lssl.stock_entry)
		self.assertFalse(lssl.error_message)
		self._created_stock_entries.append(lssl.stock_entry)

		# Verify Cloud Stock Sync Log received real ACKNOWLEDGED + is_synced=1 + local_stock_entry
		cssl = frappe.db.get_value(
			"Cloud Stock Sync Log",
			delta_id,
			["sync_status", "is_synced", "local_stock_entry", "acknowledged_at"],
			as_dict=True,
		)
		self.assertEqual(cssl.sync_status, "ACKNOWLEDGED")
		self.assertEqual(int(cssl.is_synced), 1)
		self.assertEqual(cssl.local_stock_entry, lssl.stock_entry)
		self.assertIsNotNone(cssl.acknowledged_at)

		# Verify Master Apply Audit Log entries exist
		ap_rows = frappe.db.sql(
			"SELECT `reference_doctype`, `reference_name`, `status` FROM `jk_sync_master_apply_log` WHERE `branch_id` = %s",
			(branch_id,),
			as_dict=True,
		)
		applied_pairs = {(r.reference_doctype, r.reference_name, r.status) for r in ap_rows}
		self.assertIn(("Item", new_item_code, "SUCCESS"), applied_pairs)
		self.assertIn(("POS Profile", pp_name, "SUCCESS"), applied_pairs)

	def test_03_stock_failure_logs_error_acks_cloud_failed_and_recovers_on_retry(self) -> None:
		secret = "sec3-" + self.tag
		branch_id = self._create_branch("FAIL", secret=secret)
		frappe.db.set_single_value("Branch Sync Config", "branch_id", branch_id, update_modified=False)
		frappe.db.commit()

		missing_item = f"MISSING-M12-{self.tag}"
		self._created_items.append(missing_item)
		delta_id = self._create_cloud_stock_log(
			branch_id=branch_id,
			item_code=missing_item,
			qty_change=3.0,
		)

		ack_fn = self._make_roundtrip_ack_patch(branch_id, secret)

		# 1. Branch polls get_master_updates() -> marks FETCHED
		frappe.local.request = _signed_request(
			branch_id, secret, {"last_master_data_sync": "2099-01-01 00:00:00"}
		)
		pull1 = get_master_updates()

		# 2. Branch attempts process_master_updates -> fails because Item doesn't exist yet
		with patch.object(md_mod, "ack_stock_delta", side_effect=ack_fn):
			s1 = process_master_updates({"stock_deltas": [d for d in pull1["stock_deltas"] if d["name"] == delta_id]})

		self.assertEqual(s1["stock_failed"], 1)
		self.assertEqual(s1["stock_processed"], 0)

		lssl_fail = frappe.db.get_value(
			"Local Stock Sync Log",
			delta_id,
			["status", "error_message", "stock_entry"],
			as_dict=True,
		)
		self.assertEqual(lssl_fail.status, "FAILED")
		self.assertTrue(lssl_fail.error_message)
		self.assertFalse(lssl_fail.stock_entry)

		cssl_fail = frappe.db.get_value(
			"Cloud Stock Sync Log",
			delta_id,
			["sync_status", "is_synced", "retry_count", "branch_error"],
			as_dict=True,
		)
		self.assertEqual(cssl_fail.sync_status, "FAILED")
		self.assertEqual(int(cssl_fail.is_synced), 0)
		self.assertEqual(int(cssl_fail.retry_count), 1)
		self.assertTrue(cssl_fail.branch_error)

		# 3. Subsequent Cloud poll MUST re-deliver FAILED deltas (retry_count < 10)
		frappe.local.request = _signed_request(
			branch_id, secret, {"last_master_data_sync": "2099-01-01 00:00:00"}
		)
		pull2 = get_master_updates()
		self.assertTrue(any(d["name"] == delta_id for d in pull2["stock_deltas"]))

		# 4. Now create the missing Item & re-process -> FAILED recovers to PROCESSED & ACKNOWLEDGED
		frappe.get_doc(
			{
				"doctype": "Item",
				"item_code": missing_item,
				"item_name": missing_item,
				"item_group": self.item_group,
				"stock_uom": self.uom,
				"is_stock_item": 1,
			}
		).insert(ignore_permissions=True)
		frappe.db.commit()

		with patch.object(md_mod, "ack_stock_delta", side_effect=ack_fn):
			s2 = process_master_updates({"stock_deltas": [d for d in pull2["stock_deltas"] if d["name"] == delta_id]})

		self.assertEqual(s2["stock_processed"], 1)
		self.assertEqual(s2["stock_failed"], 0)

		lssl_ok = frappe.db.get_value(
			"Local Stock Sync Log",
			delta_id,
			["status", "stock_entry", "error_message", "retry_count"],
			as_dict=True,
		)
		self.assertEqual(lssl_ok.status, "PROCESSED")
		self.assertTrue(lssl_ok.stock_entry)
		self.assertFalse(lssl_ok.error_message)
		self.assertEqual(int(lssl_ok.retry_count), 1)
		self._created_stock_entries.append(lssl_ok.stock_entry)

		cssl_ok = frappe.db.get_value(
			"Cloud Stock Sync Log",
			delta_id,
			["sync_status", "is_synced", "branch_error", "local_stock_entry"],
			as_dict=True,
		)
		self.assertEqual(cssl_ok.sync_status, "ACKNOWLEDGED")
		self.assertEqual(int(cssl_ok.is_synced), 1)
		self.assertFalse(cssl_ok.branch_error)
		self.assertEqual(cssl_ok.local_stock_entry, lssl_ok.stock_entry)

		# Verify manual reset helper works cleanly on a FAILED row
		failed_delta2 = self._create_cloud_stock_log(
			branch_id=branch_id, item_code=missing_item, qty_change=1.0, sync_status="FAILED"
		)
		frappe.db.set_value("Cloud Stock Sync Log", failed_delta2, {"retry_count": 3, "branch_error": "boom"})
		reset_res = reset_failed_cloud_stock_logs([failed_delta2])
		self.assertEqual(reset_res["updated"], 1)
		after_reset = frappe.db.get_value(
			"Cloud Stock Sync Log", failed_delta2, ["sync_status", "retry_count", "branch_error"], as_dict=True
		)
		self.assertEqual(after_reset.sync_status, "PENDING")
		self.assertEqual(int(after_reset.retry_count), 0)
		self.assertFalse(after_reset.branch_error)

	def test_04_ack_stock_delta_hmac_and_branch_isolation(self) -> None:
		secret_a = "secA-" + self.tag
		branch_a = self._create_branch("AUTHA", secret=secret_a)
		branch_b = self._create_branch("AUTHB", secret="secB-" + self.tag)
		item_code = frappe.db.get_value("Item", {"is_stock_item": 1, "disabled": 0}, "name")
		delta_b = self._create_cloud_stock_log(branch_id=branch_b, item_code=item_code, qty_change=1.0)

		# Bad signature rejected with 401
		frappe.local.request = _signed_request(
			branch_a,
			secret_a,
			{"stock_delta_id": delta_b, "status": "PROCESSED"},
			sig_override="deadbeef",
		)
		frappe.local.response = frappe._dict()
		r_bad = cloud_ack_endpoint()
		self.assertEqual(r_bad["status"], "FAILED")
		self.assertEqual(frappe.local.response.get("http_status_code"), 401)

		# Valid signature for branch_a trying to ACK branch_b's delta -> 403
		frappe.local.request = _signed_request(
			branch_a,
			secret_a,
			{"stock_delta_id": delta_b, "status": "PROCESSED"},
		)
		frappe.local.response = frappe._dict()
		r_cross = cloud_ack_endpoint()
		self.assertEqual(r_cross["status"], "FAILED")
		self.assertEqual(frappe.local.response.get("http_status_code"), 403)

	def test_05_dashboards_permissions_redaction_and_retention(self) -> None:
		secret = "TOPSECRET-" + self.tag
		branch_id = self._create_branch("DASH", secret=secret)
		frappe.db.set_single_value("Branch Sync Config", "branch_id", branch_id, update_modified=False)
		frappe.db.commit()

		# Guest must fail permission check
		frappe.set_user("Guest")
		with self.assertRaises(frappe.PermissionError):
			get_cloud_master_dashboard_data()
		with self.assertRaises(frappe.PermissionError):
			get_branch_master_dashboard_data()
		frappe.set_user("Administrator")

		cloud_data = get_cloud_master_dashboard_data({"time_range": "24h"})
		self.assertEqual(cloud_data["role"], "CLOUD")
		self.assertIn("stock_summary", cloud_data)
		self.assertIn("branch_polls", cloud_data)
		self.assertIn("master_by_doctype", cloud_data)
		self.assertNotIn(secret, json.dumps(cloud_data))

		branch_data = get_branch_master_dashboard_data({"time_range": "24h"})
		self.assertEqual(branch_data["role"], "BRANCH")
		self.assertIn("master_poller", branch_data)
		self.assertIn("apply_summary", branch_data)
		self.assertIn("stock_summary", branch_data)
		self.assertIn("local_inventory", branch_data)

		# Test retention pruning keeps recent rows and removes expired rows
		old_dt = now_datetime() - timedelta(days=45)
		new_dt = now_datetime() - timedelta(days=1)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_master_apply_log`
			(`branch_id`, `batch_id`, `reference_doctype`, `reference_name`, `action`, `status`, `synced_at`)
			VALUES (%s, %s, 'Item', %s, 'UPSERT', 'SUCCESS', %s),
			       (%s, %s, 'Item', %s, 'UPSERT', 'SUCCESS', %s)
			""",
			(
				branch_id,
				f"OLD-{self.tag}",
				f"OLD-ITEM-{self.tag}",
				old_dt,
				branch_id,
				f"NEW-{self.tag}",
				f"NEW-ITEM-{self.tag}",
				new_dt,
			),
		)
		frappe.db.commit()

		prune_res = prune_master_sync_logs(retention_days=30, batch_size=50)
		self.assertGreaterEqual(prune_res["apply_log"], 1)
		rem = frappe.db.sql(
			"SELECT `batch_id` FROM `jk_sync_master_apply_log` WHERE `branch_id` = %s",
			(branch_id,),
			as_dict=True,
		)
		remaining_batches = {r.batch_id for r in rem}
		self.assertNotIn(f"OLD-{self.tag}", remaining_batches)
		self.assertIn(f"NEW-{self.tag}", remaining_batches)
