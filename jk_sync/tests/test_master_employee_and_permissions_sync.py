"""Comprehensive tests for Employee, HR Master, Role/Page/Dashboard Permission Sync,
Authoritative Snapshots, Live Bootstrap Cursors, and Rolling-Upgrade Safety in jk_sync.

Runs strictly on development.localhost with full isolation and guaranteed cleanup.
"""

from __future__ import annotations

import json
import unittest

import frappe
from frappe.boot import get_allowed_pages

from jk_sync.api.master import get_master_updates
from jk_sync.sync.master_dashboard_api import (
	get_branch_master_dashboard_data,
	get_cloud_master_dashboard_data,
)
from jk_sync.sync.master_data import process_master_updates
from jk_sync.sync.master_registry import (
	AUTHORITATIVE_SINGLE_DOCTYPES,
	AUTHORITATIVE_SNAPSHOT_DOCTYPES,
	BOOTSTRAP_CURSOR_DEFAULT_KEY,
	BOOTSTRAP_DONE,
	BOOTSTRAP_ELIGIBLE_DOCTYPES,
	MASTER_MONITOR_DOCTYPES,
	MASTER_SYNC_DOCTYPES,
	apply_authoritative_single,
	apply_authoritative_snapshot,
	build_authoritative_single,
	build_authoritative_snapshot,
	compute_local_single_hashes,
	compute_local_snapshot_hashes,
	get_pending_bootstrap_cursors,
	invalidate_permission_and_ui_caches,
)


def _wire_roundtrip(obj: dict) -> dict:
	"""Simulate exact HTTP JSON serialization via Frappe's response serializer."""
	return json.loads(frappe.as_json(obj))


def _mock_cloud_request(payload: dict, branch_id: str = "TEST-MASTER-BR"):
	raw_bytes = json.dumps(payload).encode("utf-8")
	return type(
		"MockRequest",
		(),
		{
			"headers": {"X-Branch-ID": branch_id},
			"get_data": staticmethod(lambda: raw_bytes),
		},
	)()


class TestMasterEmployeeAndPermissionsSync(unittest.TestCase):
	def setUp(self):
		self._orig_user = frappe.session.user
		frappe.set_user("Administrator")

		# Snapshot exact pre-test state of authoritative tables, defaults, and Branch Sync Config
		self._orig_custom_docperm = build_authoritative_snapshot("Custom DocPerm")
		self._orig_custom_role = build_authoritative_snapshot("Custom Role")
		self._orig_user_perm = build_authoritative_snapshot("User Permission")
		self._orig_ceo_access = build_authoritative_single("CEO Dashboard Access")
		_bs_rows = frappe.db.sql(
			"SELECT `defvalue` FROM `tabDefaultValue` WHERE `defkey` = %s AND `parent` = '__default' ORDER BY `modified` DESC LIMIT 1",
			(BOOTSTRAP_CURSOR_DEFAULT_KEY,),
		)
		self._orig_bootstrap_default = _bs_rows[0][0] if _bs_rows else None
		self._orig_last_master_sync = frappe.db.get_single_value("Branch Sync Config", "last_master_data_sync")
		self._orig_request = getattr(frappe, "request", None)

		self._created_docs: list[tuple[str, str]] = []
		self._cleanup_callbacks = []

	def tearDown(self):
		frappe.set_user("Administrator")
		frappe.request = self._orig_request

		for cb in reversed(self._cleanup_callbacks):
			try:
				cb()
			except Exception:
				pass

		# Restore authoritative snapshots & single cleanly
		if self._orig_custom_docperm is not None:
			apply_authoritative_snapshot("Custom DocPerm", self._orig_custom_docperm)
		if self._orig_custom_role is not None:
			apply_authoritative_snapshot("Custom Role", self._orig_custom_role)
		if self._orig_user_perm is not None:
			apply_authoritative_snapshot("User Permission", self._orig_user_perm)
		if self._orig_ceo_access is not None:
			apply_authoritative_single("CEO Dashboard Access", self._orig_ceo_access)

		# Remove any synthetic documents created in tests (reverse order)
		for dt, name in reversed(self._created_docs):
			try:
				if frappe.db.exists(dt, name):
					frappe.delete_doc(dt, name, force=True, ignore_permissions=True)
			except Exception:
				try:
					frappe.db.sql(f"DELETE FROM `tab{dt}` WHERE `name` = %s", (name,))
				except Exception:
					pass

		# Clean synthetic apply logs & poll logs created by tests
		try:
			frappe.db.sql("DELETE FROM `jk_sync_cloud_master_poll` WHERE `branch_id` = 'TEST-MASTER-BR'")
		except Exception:
			pass

		# Restore bootstrap default & Branch Sync Config.last_master_data_sync
		if self._orig_bootstrap_default is None:
			frappe.db.sql(
				"DELETE FROM `tabDefaultValue` WHERE `defkey` = %s AND `parent` = '__default'",
				(BOOTSTRAP_CURSOR_DEFAULT_KEY,),
			)
			frappe.cache_manager.clear_defaults_cache("__default")
		else:
			frappe.db.set_default(BOOTSTRAP_CURSOR_DEFAULT_KEY, self._orig_bootstrap_default)

		frappe.db.set_value(
			"Branch Sync Config",
			"Branch Sync Config",
			"last_master_data_sync",
			self._orig_last_master_sync,
			update_modified=False,
		)

		invalidate_permission_and_ui_caches({"Custom DocPerm", "Custom Role", "User Permission", "Page", "Workspace"})
		frappe.db.commit()
		frappe.set_user(self._orig_user)

	def _track(self, dt: str, name: str):
		self._created_docs.append((dt, name))

	# ------------------------------------------------------------------
	# 1. Registry Integrity & Biometric Exclusion
	# ------------------------------------------------------------------
	def test_01_registry_integrity_and_exclusions(self):
		self.assertEqual(len(MASTER_SYNC_DOCTYPES), len(set(MASTER_SYNC_DOCTYPES)))
		self.assertEqual(len(BOOTSTRAP_ELIGIBLE_DOCTYPES), len(set(BOOTSTRAP_ELIGIBLE_DOCTYPES)))
		self.assertEqual(len(AUTHORITATIVE_SNAPSHOT_DOCTYPES), len(set(AUTHORITATIVE_SNAPSHOT_DOCTYPES)))
		self.assertEqual(len(MASTER_MONITOR_DOCTYPES), len(set(MASTER_MONITOR_DOCTYPES)))

		idx = {dt: i for i, dt in enumerate(MASTER_SYNC_DOCTYPES)}
		# Role & profile dependency order
		self.assertLess(idx["Role"], idx["Role Profile"])
		self.assertLess(idx["Role Profile"], idx["User"])
		self.assertLess(idx["Module Profile"], idx["User"])

		# Employee dependency order
		for dep in ("Company", "Branch", "Department", "Designation", "User", "Gender", "Salutation", "Employment Type", "Holiday List", "Employee Grade", "Shift Type"):
			self.assertLess(idx[dep], idx["Employee"], f"{dep} must precede Employee")
		self.assertLess(idx["Holiday List"], idx["Shift Type"])
		self.assertLess(idx["Employee"], idx["Sales Person"])

		# Dashboard & Workspace dependency order
		self.assertLess(idx["Dashboard Chart"], idx["Dashboard"])
		self.assertLess(idx["Number Card"], idx["Dashboard"])
		self.assertLess(idx["Dashboard"], idx["Workspace"])

		# Biometric transactional & node-local DocTypes must NEVER be in jk_sync Master Data
		forbidden = {
			"Attendance Sync Config",
			"Biometric Device",
			"Biometric Punch Log",
			"Attendance Sync Outbox",
			"Attendance Sync Inbox",
			"Attendance Sync Run Log",
			"Employee Checkin",
			"Attendance",
			"Shift Assignment",
			"Cloud Branch Master",
		}
		all_synced = set(MASTER_SYNC_DOCTYPES) | set(AUTHORITATIVE_SNAPSHOT_DOCTYPES) | set(AUTHORITATIVE_SINGLE_DOCTYPES)
		self.assertFalse(forbidden & all_synced, f"Forbidden DocTypes found in registry: {forbidden & all_synced}")

	# ------------------------------------------------------------------
	# 2. Employee + HR Master Round-Trip, Tree Rebuild, Shift Guard, PIN Unique Swap
	# ------------------------------------------------------------------
	def test_02_employee_and_hr_dependencies_full_roundtrip_and_unique_pin_reassignment(self):
		company = frappe.db.get_value("Company", {}, "name")
		self.assertTrue(company, "At least one Company must exist on development.localhost")

		gender_name = "_Test_Gender_Sync"
		sal_name = "_Test_Sal_Sync"
		et_name = "_Test_EmpType_Sync"
		hl_name = "_Test_HolidayList_Sync"
		grade_name = "_Test_Grade_Sync"
		shift_name = "_Test_Shift_Sync"
		mgr_name = "_TEST-EMP-MGR-001"
		sub_name = "_TEST-EMP-SUB-002"

		# Create synthetic HR masters on "Cloud"
		for dt, fields in (
			("Gender", {"gender": gender_name}),
			("Salutation", {"salutation": sal_name}),
			("Employment Type", {"employee_type_name": et_name}),
			("Employee Grade", {"name": grade_name}),
		):
			doc = frappe.get_doc({"doctype": dt, **fields})
			doc.insert(ignore_permissions=True)
			self._track(dt, doc.name)

		hl = frappe.get_doc(
			{
				"doctype": "Holiday List",
				"holiday_list_name": hl_name,
				"from_date": "2026-01-01",
				"to_date": "2026-12-31",
				"holidays": [{"holiday_date": "2026-03-21", "description": "Nowruz Test"}],
			}
		)
		hl.insert(ignore_permissions=True)
		self._track("Holiday List", hl.name)

		shift = frappe.get_doc(
			{
				"doctype": "Shift Type",
				"name": shift_name,
				"start_time": "08:00:00",
				"end_time": "17:00:00",
				"holiday_list": hl.name,
				"enable_auto_attendance": 1,
				"auto_update_last_sync": 1,
			}
		)
		shift.flags.ignore_validate = True
		shift.insert(ignore_permissions=True, set_name=shift_name)
		self._track("Shift Type", shift.name)

		mgr = frappe.get_doc(
			{
				"doctype": "Employee",
				"employee_number": mgr_name,
				"first_name": "SyncMgr",
				"gender": gender_name,
				"salutation": sal_name,
				"employment_type": et_name,
				"holiday_list": hl.name,
				"grade": grade_name,
				"default_shift": shift.name,
				"company": company,
				"date_of_birth": "1990-01-10",
				"date_of_joining": "2024-01-01",
				"status": "Active",
				"attendance_device_id": "998871",
			}
		)
		mgr.insert(ignore_permissions=True, set_name=mgr_name)
		self._track("Employee", mgr.name)

		sub = frappe.get_doc(
			{
				"doctype": "Employee",
				"employee_number": sub_name,
				"first_name": "SyncSub",
				"gender": gender_name,
				"company": company,
				"reports_to": mgr.name,
				"default_shift": shift.name,
				"date_of_birth": "1995-05-15",
				"date_of_joining": "2025-02-01",
				"status": "Active",
				"attendance_device_id": "998872",
				"education": [{"school_univ": "Kabul Univ", "qualification": "BS", "level": "Graduate"}],
			}
		)
		sub.insert(ignore_permissions=True, set_name=sub_name)
		self._track("Employee", sub.name)

		# Serialize exactly as Cloud API does
		payload = _wire_roundtrip(
			{
				"master_data": {
					"Gender": [frappe.get_doc("Gender", gender_name).as_dict()],
					"Salutation": [frappe.get_doc("Salutation", sal_name).as_dict()],
					"Employment Type": [frappe.get_doc("Employment Type", et_name).as_dict()],
					"Holiday List": [frappe.get_doc("Holiday List", hl.name).as_dict()],
					"Employee Grade": [frappe.get_doc("Employee Grade", grade_name).as_dict()],
					"Shift Type": [frappe.get_doc("Shift Type", shift.name).as_dict()],
					"Employee": [
						frappe.get_doc("Employee", sub.name).as_dict(),  # Deliberately out of order to test lft sort
						frappe.get_doc("Employee", mgr.name).as_dict(),
					],
				}
			}
		)

		# Simulate clean Local Branch where none of these exist yet
		for dt, name in (
			("Employee", sub_name),
			("Employee", mgr_name),
			("Shift Type", shift_name),
			("Employee Grade", grade_name),
			("Holiday List", hl_name),
			("Employment Type", et_name),
			("Salutation", sal_name),
			("Gender", gender_name),
		):
			frappe.delete_doc(dt, name, force=True, ignore_permissions=True)

		summary = process_master_updates(payload)
		self.assertEqual(summary["master_failed"], 0, f"Unexpected master sync failure: {summary}")
		self.assertEqual(summary["master_applied"], 8)

		# Verify Holiday child row & Employee Education child row
		self.assertEqual(frappe.db.count("Holiday", {"parent": hl_name, "parenttype": "Holiday List"}), 1)
		self.assertEqual(frappe.db.count("Employee Education", {"parent": sub_name, "parenttype": "Employee"}), 1)

		# CRITICAL SAFEGUARD: Local Branch Shift Type must disable Auto Attendance!
		local_shift = frappe.db.get_value(
			"Shift Type",
			shift_name,
			["enable_auto_attendance", "auto_update_last_sync"],
			as_dict=True,
		)
		self.assertEqual(local_shift.enable_auto_attendance, 0)
		self.assertEqual(local_shift.auto_update_last_sync, 0)

		# Verify nested-set tree rebuilt via reports_to
		mgr_lft, mgr_rgt = frappe.db.get_value("Employee", mgr_name, ["lft", "rgt"])
		sub_lft, sub_rgt = frappe.db.get_value("Employee", sub_name, ["lft", "rgt"])
		self.assertTrue(mgr_lft < sub_lft < sub_rgt < mgr_rgt, f"Invalid Employee tree: mgr=({mgr_lft},{mgr_rgt}) sub=({sub_lft},{sub_rgt})")

		# CRITICAL UNIQUE PIN REASSIGNMENT TEST:
		# Move PIN "998872" from SUB to MGR, sending MGR BEFORE SUB (would raise MariaDB 1062 if unprotected!)
		mgr_swap = frappe.get_doc("Employee", mgr_name).as_dict()
		sub_swap = frappe.get_doc("Employee", sub_name).as_dict()
		mgr_swap["attendance_device_id"] = "998872"
		sub_swap["attendance_device_id"] = ""  # Empty string must normalize to NULL, never collide!

		swap_summary = process_master_updates(_wire_roundtrip({"master_data": {"Employee": [mgr_swap, sub_swap]}}))
		self.assertEqual(swap_summary["master_failed"], 0)
		self.assertEqual(frappe.db.get_value("Employee", mgr_name, "attendance_device_id"), "998872")
		self.assertIsNone(frappe.db.get_value("Employee", sub_name, "attendance_device_id"))

	# ------------------------------------------------------------------
	# 3. POS Page (point-of-sale) Add / Remove / Reset via Custom Role + Cache Invalidation
	# ------------------------------------------------------------------
	def test_03_pos_page_permission_add_remove_reset_via_custom_role_and_cache(self):
		role_name = "_Test_POS_Page_Role"
		user_email = "test_pos_page_sync@example.com"

		role_doc = frappe.get_doc({"doctype": "Role", "role_name": role_name})
		role_doc.insert(ignore_permissions=True)
		self._track("Role", role_doc.name)

		user_doc = frappe.get_doc(
			{
				"doctype": "User",
				"email": user_email,
				"first_name": "POSPageTest",
				"enabled": 1,
				"send_welcome_email": 0,
				"roles": [{"role": role_name}],
			}
		)
		user_doc.insert(ignore_permissions=True)
		self._track("User", user_doc.name)

		# Record original standard Has Role count on Page point-of-sale
		orig_pos_page_roles = sorted(
			frappe.get_all(
				"Has Role",
				filters={"parent": "point-of-sale", "parenttype": "Page"},
				pluck="role",
			)
		)

		# Warm cached allowed pages for test user (should NOT include point-of-sale initially)
		frappe.set_user(user_email)
		allowed_before = get_allowed_pages(cache=True)
		self.assertNotIn("point-of-sale", allowed_before)
		frappe.set_user("Administrator")

		# Step A: Grant point-of-sale to _Test_POS_Page_Role via authoritative Custom Role snapshot
		base_snap = build_authoritative_snapshot("Custom Role")
		rows_grant = [r for r in base_snap["rows"] if r.get("page") != "point-of-sale"]
		rows_grant.append(
			{
				"name": "testcrpos01",
				"page": "point-of-sale",
				"report": None,
				"ref_doctype": None,
				"roles": [role_name, "System Manager"],
			}
		)
		from jk_sync.sync.master_registry import compute_snapshot_rows_sha256

		grant_snap = {
			"doctype": "Custom Role",
			"count": len(rows_grant),
			"sha256": compute_snapshot_rows_sha256("Custom Role", rows_grant),
			"rows": rows_grant,
		}

		res_grant = process_master_updates(_wire_roundtrip({"authoritative_snapshots": {"Custom Role": grant_snap}}))
		self.assertEqual(res_grant["snapshots_applied"], 1)
		self.assertEqual(res_grant["snapshots_failed"], 0)
		self.assertEqual(compute_local_snapshot_hashes()["Custom Role"], grant_snap["sha256"])

		# Cache MUST be invalidated so get_allowed_pages(cache=True) immediately reflects grant!
		frappe.set_user(user_email)
		allowed_after_grant = get_allowed_pages(cache=True)
		self.assertIn("point-of-sale", allowed_after_grant)
		frappe.set_user("Administrator")

		# Step B: Remove _Test_POS_Page_Role from point-of-sale on Cloud
		rows_revoke = [r for r in base_snap["rows"] if r.get("page") != "point-of-sale"]
		rows_revoke.append(
			{
				"name": "testcrpos01",
				"page": "point-of-sale",
				"report": None,
				"ref_doctype": None,
				"roles": ["System Manager"],
			}
		)
		revoke_snap = {
			"doctype": "Custom Role",
			"count": len(rows_revoke),
			"sha256": compute_snapshot_rows_sha256("Custom Role", rows_revoke),
			"rows": rows_revoke,
		}
		res_revoke = process_master_updates(_wire_roundtrip({"authoritative_snapshots": {"Custom Role": revoke_snap}}))
		self.assertEqual(res_revoke["snapshots_applied"], 1)
		self.assertEqual(res_revoke["snapshots_failed"], 0)

		frappe.set_user(user_email)
		allowed_after_revoke = get_allowed_pages(cache=True)
		self.assertNotIn("point-of-sale", allowed_after_revoke)
		frappe.set_user("Administrator")

		# Step C: Reset to Defaults (hard DELETE of point-of-sale Custom Role row)
		res_reset = process_master_updates(_wire_roundtrip({"authoritative_snapshots": {"Custom Role": base_snap}}))
		self.assertEqual(res_reset["snapshots_applied"], 1)
		self.assertFalse(frappe.db.exists("Custom Role", "testcrpos01"))
		self.assertEqual(
			frappe.db.count("Has Role", {"parent": "testcrpos01", "parenttype": "Custom Role"}),
			0,
		)
		# Standard Page Has Role rows must be 100% untouched!
		after_pos_page_roles = sorted(
			frappe.get_all(
				"Has Role",
				filters={"parent": "point-of-sale", "parenttype": "Page"},
				pluck="role",
			)
		)
		self.assertEqual(orig_pos_page_roles, after_pos_page_roles)

	# ------------------------------------------------------------------
	# 4. Child Table parenttype Isolation Bug Fix (Has Role shared across Page/Workspace/User)
	# ------------------------------------------------------------------
	def test_04_child_table_parenttype_isolation(self):
		shared_name = "_test-shared-parent-has-role"
		page_doc = frappe.get_doc(
			{
				"doctype": "Page",
				"page_name": shared_name,
				"title": "Test Shared Page",
				"module": "Core",
				"standard": "No",
				"roles": [{"role": "System Manager"}],
			}
		)
		page_doc.insert(ignore_permissions=True)
		self._track("Page", page_doc.name)

		ws_doc = frappe.get_doc(
			{
				"doctype": "Workspace",
				"label": shared_name,
				"title": shared_name,
				"module": "Core",
				"public": 1,
				"roles": [{"role": "System Manager"}],
			}
		)
		ws_doc.insert(ignore_permissions=True)
		self._track("Workspace", ws_doc.name)

		# Now sync an update to Page with roles=[] — Workspace's Has Role MUST survive!
		page_update = page_doc.as_dict()
		page_update["roles"] = []
		summary = process_master_updates(_wire_roundtrip({"master_data": {"Page": [page_update]}}))
		self.assertEqual(summary["master_failed"], 0)
		self.assertEqual(
			frappe.db.count("Has Role", {"parent": shared_name, "parenttype": "Page", "parentfield": "roles"}),
			0,
		)
		self.assertEqual(
			frappe.db.count("Has Role", {"parent": shared_name, "parenttype": "Workspace", "parentfield": "roles"}),
			1,
			"Updating Page deleted Workspace's Has Role rows — parenttype filter missing!",
		)

	# ------------------------------------------------------------------
	# 5. Role Permissions Manager (Custom DocPerm) Add/Delete/Self-Heal + Savepoint Protection
	# ------------------------------------------------------------------
	def test_05_role_permissions_manager_add_delete_self_heal_and_savepoint(self):
		from jk_sync.sync.master_registry import compute_snapshot_rows_sha256

		base_snap = build_authoritative_snapshot("Custom DocPerm")
		self.assertIsNotNone(base_snap)
		orig_count = base_snap["count"]

		# Add synthetic Custom DocPerm row
		new_row = {
			"name": "testcdp9999",
			"parent": "ToDo",
			"role": "Guest",
			"if_owner": 0,
			"permlevel": 0,
			"select": 0,
			"read": 1,
			"write": 0,
			"create": 0,
			"delete": 0,
			"submit": 0,
			"cancel": 0,
			"amend": 0,
			"report": 0,
			"export": 0,
			"import": 0,
			"share": 0,
			"print": 0,
			"email": 0,
		}
		rows_added = [*base_snap["rows"], new_row]
		added_snap = {
			"doctype": "Custom DocPerm",
			"count": len(rows_added),
			"sha256": compute_snapshot_rows_sha256("Custom DocPerm", rows_added),
			"rows": rows_added,
		}

		res1 = process_master_updates(_wire_roundtrip({"authoritative_snapshots": {"Custom DocPerm": added_snap}}))
		self.assertEqual(res1["snapshots_applied"], 1)
		self.assertEqual(res1["snapshots_failed"], 0)
		self.assertTrue(frappe.db.exists("Custom DocPerm", "testcdp9999"))
		self.assertEqual(compute_local_snapshot_hashes()["Custom DocPerm"], added_snap["sha256"])

		# Corrupted/tampered snapshot (empty rows with wrong SHA-256) MUST fail safely without wiping table!
		tampered = {
			"doctype": "Custom DocPerm",
			"count": 0,
			"sha256": "0" * 64,
			"rows": [],
		}
		res_bad = process_master_updates(_wire_roundtrip({"authoritative_snapshots": {"Custom DocPerm": tampered}}))
		self.assertEqual(res_bad["snapshots_failed"], 1)
		self.assertEqual(frappe.db.count("Custom DocPerm"), orig_count + 1)
		self.assertTrue(frappe.db.exists("Custom DocPerm", "testcdp9999"))

		# Delete/Restore Original Permissions: apply base_snap (without testcdp9999)
		res_del = process_master_updates(_wire_roundtrip({"authoritative_snapshots": {"Custom DocPerm": base_snap}}))
		self.assertEqual(res_del["snapshots_applied"], 1)
		self.assertFalse(frappe.db.exists("Custom DocPerm", "testcdp9999"))
		self.assertEqual(frappe.db.count("Custom DocPerm"), orig_count)

		# Self-heal test: simulate local bench migrate drift, then poll Cloud with stale local hash
		stale_hashes = compute_local_snapshot_hashes()
		stale_hashes["Custom DocPerm"] = "f" * 64
		frappe.request = _mock_cloud_request(
			{
				"last_master_data_sync": "2099-01-01 00:00:00",
				"supports_authoritative_snapshots": True,
				"snapshot_hashes": stale_hashes,
				"single_hashes": compute_local_single_hashes(),
				"bootstrap_cursors": {},
			}
		)
		cloud_resp = _wire_roundtrip(get_master_updates())
		self.assertIn("Custom DocPerm", cloud_resp["authoritative_snapshots"])
		self.assertEqual(cloud_resp["authoritative_snapshots"]["Custom DocPerm"]["sha256"], base_snap["sha256"])

		# Next poll with matching live hashes returns ZERO authoritative snapshot bytes!
		frappe.request = _mock_cloud_request(
			{
				"last_master_data_sync": "2099-01-01 00:00:00",
				"supports_authoritative_snapshots": True,
				"snapshot_hashes": compute_local_snapshot_hashes(),
				"single_hashes": compute_local_single_hashes(),
				"bootstrap_cursors": {},
			}
		)
		idle_resp = _wire_roundtrip(get_master_updates())
		self.assertEqual(idle_resp["authoritative_snapshots"], {})
		self.assertEqual(idle_resp["authoritative_singles"], {})

	# ------------------------------------------------------------------
	# 6. User Permission Add & Delete Sync
	# ------------------------------------------------------------------
	def test_06_user_permission_add_and_delete_sync(self):
		from jk_sync.sync.master_registry import compute_snapshot_rows_sha256

		company = frappe.db.get_value("Company", {}, "name")
		base_snap = build_authoritative_snapshot("User Permission")
		new_up = {
			"name": "testup9999",
			"user": "Administrator",
			"allow": "Company",
			"for_value": company,
			"is_default": 0,
			"apply_to_all_doctypes": 1,
			"applicable_for": None,
			"hide_descendants": 0,
		}
		rows_added = [*base_snap["rows"], new_up]
		added_snap = {
			"doctype": "User Permission",
			"count": len(rows_added),
			"sha256": compute_snapshot_rows_sha256("User Permission", rows_added),
			"rows": rows_added,
		}

		res1 = process_master_updates(_wire_roundtrip({"authoritative_snapshots": {"User Permission": added_snap}}))
		self.assertEqual(res1["snapshots_applied"], 1)
		self.assertTrue(frappe.db.exists("User Permission", "testup9999"))
		self.assertEqual(compute_local_snapshot_hashes()["User Permission"], added_snap["sha256"])

		# Delete sync
		res2 = process_master_updates(_wire_roundtrip({"authoritative_snapshots": {"User Permission": base_snap}}))
		self.assertEqual(res2["snapshots_applied"], 1)
		self.assertFalse(frappe.db.exists("User Permission", "testup9999"))

	# ------------------------------------------------------------------
	# 7. Role Profile, Module Profile, Dashboard Chart, Number Card, Dashboard, Workspace Sync
	# ------------------------------------------------------------------
	def test_07_profiles_dashboards_and_workspaces_sync(self):
		rp_name = "_Test_RP_Sync"
		mp_name = "_Test_MP_Sync"
		chart_name = "_Test_Chart_Sync"
		card_name = "_Test_Card_Sync"
		dash_name = "_Test_Dash_Sync"
		ws_name = "_Test_WS_Sync"

		rp = frappe.get_doc({"doctype": "Role Profile", "role_profile": rp_name, "roles": [{"role": "Sales User"}]})
		rp.insert(ignore_permissions=True)
		self._track("Role Profile", rp.name)

		mp = frappe.get_doc({"doctype": "Module Profile", "module_profile_name": mp_name, "block_modules": [{"module": "Assets"}]})
		mp.insert(ignore_permissions=True)
		self._track("Module Profile", mp.name)

		chart = frappe.get_doc(
			{
				"doctype": "Dashboard Chart",
				"chart_name": chart_name,
				"chart_type": "Count",
				"document_type": "ToDo",
				"based_on": "creation",
				"timespan": "Last Year",
				"time_interval": "Monthly",
				"timeseries": 1,
				"type": "Bar",
				"filters_json": "[]",
				"roles": [{"role": "System Manager"}],
			}
		)
		chart.insert(ignore_permissions=True)
		self._track("Dashboard Chart", chart.name)

		card = frappe.get_doc(
			{
				"doctype": "Number Card",
				"label": card_name,
				"type": "Document Type",
				"document_type": "ToDo",
				"function": "Count",
				"filters_json": "[]",
				"is_public": 1,
			}
		)
		card.insert(ignore_permissions=True)
		self._track("Number Card", card.name)

		dash = frappe.get_doc(
			{
				"doctype": "Dashboard",
				"dashboard_name": dash_name,
				"charts": [{"chart": chart.name, "width": "Half"}],
				"cards": [{"card": card.name}],
			}
		)
		dash.insert(ignore_permissions=True)
		self._track("Dashboard", dash.name)

		ws = frappe.get_doc(
			{
				"doctype": "Workspace",
				"label": ws_name,
				"title": ws_name,
				"module": "Core",
				"public": 1,
				"roles": [{"role": "Sales User"}],
			}
		)
		ws.insert(ignore_permissions=True)
		self._track("Workspace", ws.name)

		payload = _wire_roundtrip(
			{
				"master_data": {
					"Role Profile": [rp.as_dict()],
					"Module Profile": [mp.as_dict()],
					"Dashboard Chart": [chart.as_dict()],
					"Number Card": [card.as_dict()],
					"Dashboard": [dash.as_dict()],
					"Workspace": [ws.as_dict()],
				}
			}
		)

		# Delete locally and re-apply via sync
		for dt, nm in (
			("Workspace", ws.name),
			("Dashboard", dash.name),
			("Number Card", card.name),
			("Dashboard Chart", chart.name),
			("Module Profile", mp.name),
			("Role Profile", rp.name),
		):
			frappe.delete_doc(dt, nm, force=True, ignore_permissions=True)

		summary = process_master_updates(payload)
		self.assertEqual(summary["master_failed"], 0, f"Dashboard/Profile sync failed: {summary}")
		self.assertEqual(summary["master_applied"], 6)
		self.assertEqual(frappe.db.count("Has Role", {"parent": rp_name, "parenttype": "Role Profile"}), 1)
		self.assertEqual(frappe.db.count("Block Module", {"parent": mp_name, "parenttype": "Module Profile"}), 1)
		self.assertEqual(frappe.db.count("Dashboard Chart Link", {"parent": dash_name, "parenttype": "Dashboard"}), 1)
		self.assertEqual(frappe.db.count("Number Card Link", {"parent": dash_name, "parenttype": "Dashboard"}), 1)
		self.assertEqual(frappe.db.count("Has Role", {"parent": ws_name, "parenttype": "Workspace"}), 1)

	# ------------------------------------------------------------------
	# 8. Single DocType CEO Dashboard Access Add/Edit/Remove + Zero-Byte Idle
	# ------------------------------------------------------------------
	def test_08_ceo_dashboard_access_single_doctype_sync(self):
		if not frappe.db.exists("DocType", "CEO Dashboard Access"):
			self.skipTest("CEO Dashboard Access not installed on site")

		from jk_sync.sync.master_registry import _canonical_json_sha256, _canonicalize_single_payload

		tab_rows = [
			{
				"name": "testceotab01",
				"tab": "Executive Overview",
				"assign_by": "Role",
				"role": "Sales Manager",
				"user": None,
				"enabled": 1,
			},
			{
				"name": "testceotab02",
				"tab": "Branch Sales & POS",
				"assign_by": "User",
				"role": None,
				"user": "Administrator",
				"enabled": 1,
			},
		]
		canon = _canonicalize_single_payload("CEO Dashboard Access", {}, {"tab_permissions": tab_rows})
		snap = {
			"doctype": "CEO Dashboard Access",
			"singles": canon["singles"],
			"tables": canon["tables"],
			"sha256": _canonical_json_sha256(canon),
		}

		res = process_master_updates(_wire_roundtrip({"authoritative_singles": {"CEO Dashboard Access": snap}}))
		self.assertEqual(res["snapshots_applied"], 1)
		self.assertEqual(res["snapshots_failed"], 0)
		self.assertEqual(frappe.db.count("CEO Dashboard Tab Permission", {"parent": "CEO Dashboard Access"}), 2)
		self.assertEqual(compute_local_single_hashes()["CEO Dashboard Access"], snap["sha256"])

		# Next poll returns ZERO bytes for authoritative_singles!
		frappe.request = _mock_cloud_request(
			{
				"last_master_data_sync": "2099-01-01 00:00:00",
				"supports_authoritative_snapshots": True,
				"snapshot_hashes": compute_local_snapshot_hashes(),
				"single_hashes": compute_local_single_hashes(),
				"bootstrap_cursors": {},
			}
		)
		idle_resp = _wire_roundtrip(get_master_updates())
		self.assertEqual(idle_resp["authoritative_singles"], {})

		# Tampered SHA-256 single snapshot must fail safely and leave existing 2 rows intact!
		bad_single = dict(snap, sha256="1" * 64, tables={"tab_permissions": []})
		res_bad = process_master_updates(_wire_roundtrip({"authoritative_singles": {"CEO Dashboard Access": bad_single}}))
		self.assertEqual(res_bad["snapshots_failed"], 1)
		self.assertEqual(frappe.db.count("CEO Dashboard Tab Permission", {"parent": "CEO Dashboard Access"}), 2)

		# Removing one row syncs cleanly!
		canon2 = _canonicalize_single_payload("CEO Dashboard Access", {}, {"tab_permissions": [tab_rows[0]]})
		snap2 = {
			"doctype": "CEO Dashboard Access",
			"singles": canon2["singles"],
			"tables": canon2["tables"],
			"sha256": _canonical_json_sha256(canon2),
		}
		res2 = process_master_updates(_wire_roundtrip({"authoritative_singles": {"CEO Dashboard Access": snap2}}))
		self.assertEqual(res2["snapshots_applied"], 1)
		self.assertEqual(frappe.db.count("CEO Dashboard Tab Permission", {"parent": "CEO Dashboard Access"}), 1)

	# ------------------------------------------------------------------
	# 9. Live Production Bootstrap Cursors (Backfill New DocTypes Without Rewinding Cursor)
	# ------------------------------------------------------------------
	def test_09_live_production_bootstrap_cursors_no_item_redownload(self):
		# Simulate a live production branch already synced far into the future
		future_cursor = "2099-01-01 00:00:00"
		frappe.db.set_value("Branch Sync Config", "Branch Sync Config", "last_master_data_sync", future_cursor, update_modified=False)
		frappe.db.sql(
			"DELETE FROM `tabDefaultValue` WHERE `defkey` = %s AND `parent` = '__default'",
			(BOOTSTRAP_CURSOR_DEFAULT_KEY,),
		)

		pending_before = get_pending_bootstrap_cursors()
		self.assertIn("Employee", pending_before)
		self.assertIn("Workspace", pending_before)
		self.assertNotIn("Item", pending_before)
		self.assertNotIn("Customer", pending_before)

		# Poll Cloud with future main cursor + pending bootstrap cursors
		frappe.request = _mock_cloud_request(
			{
				"last_master_data_sync": future_cursor,
				"supports_authoritative_snapshots": True,
				"snapshot_hashes": compute_local_snapshot_hashes(),
				"single_hashes": compute_local_single_hashes(),
				"bootstrap_cursors": pending_before,
			}
		)
		resp = _wire_roundtrip(get_master_updates())
		self.assertEqual(resp["status"], "SUCCESS")

		# Existing regular heavy DocTypes MUST NOT be re-downloaded!
		self.assertNotIn("Item", resp["master_data"])
		self.assertNotIn("Customer", resp["master_data"])
		self.assertNotIn("Account", resp["master_data"])

		# Newly added DocTypes with existing rows (e.g. Gender, Page, Workspace) ARE backfilled!
		self.assertIn("Gender", resp["master_data"])
		self.assertIn("Page", resp["master_data"])
		self.assertEqual(resp["bootstrap_next_cursors"].get("Employee"), BOOTSTRAP_DONE)
		self.assertEqual(resp["bootstrap_next_cursors"].get("Gender"), BOOTSTRAP_DONE)

		# Apply batch -> bootstrap cursors mark DONE, and main cursor is NEVER rewound!
		summary = process_master_updates(resp)
		self.assertEqual(summary["master_failed"], 0, f"Bootstrap apply failed: {summary}")
		self.assertEqual(get_pending_bootstrap_cursors(), {})
		self.assertEqual(
			str(frappe.db.get_single_value("Branch Sync Config", "last_master_data_sync")),
			future_cursor,
		)

		# Poll #2 (steady state): 0 master_data, 0 snapshots, 0 singles!
		frappe.request = _mock_cloud_request(
			{
				"last_master_data_sync": future_cursor,
				"supports_authoritative_snapshots": True,
				"snapshot_hashes": compute_local_snapshot_hashes(),
				"single_hashes": compute_local_single_hashes(),
				"bootstrap_cursors": get_pending_bootstrap_cursors(),
			}
		)
		resp2 = _wire_roundtrip(get_master_updates())
		self.assertEqual(resp2["master_data"], {})
		self.assertEqual(resp2["authoritative_snapshots"], {})
		self.assertEqual(resp2["authoritative_singles"], {})
		self.assertEqual(resp2["bootstrap_next_cursors"], {})

	# ------------------------------------------------------------------
	# 10. Rolling-Upgrade Backward Compatibility & Session/Lock-Safe Cache Clear
	# ------------------------------------------------------------------
	def test_10_rolling_upgrade_compatibility_and_session_lock_safety(self):
		# A. Old Branch (no supports_authoritative_snapshots) talking to New Cloud
		frappe.request = _mock_cloud_request({"last_master_data_sync": "2000-01-01 00:00:00"})
		legacy_resp = _wire_roundtrip(get_master_updates())
		self.assertEqual(legacy_resp["status"], "SUCCESS")
		self.assertNotIn("authoritative_snapshots", legacy_resp)
		self.assertNotIn("authoritative_singles", legacy_resp)
		self.assertNotIn("bootstrap_next_cursors", legacy_resp)
		# Legacy branch still receives Custom DocPerm in master_data!
		self.assertIn("Custom DocPerm", legacy_resp["master_data"])

		# B. New Branch talking to Old Cloud (response has no authoritative_* or bootstrap_next_cursors keys)
		old_cloud_resp = {
			"status": "SUCCESS",
			"has_more": False,
			"next_sync_timestamp": "2099-01-01 00:00:00",
			"stock_deltas": [],
			"customer_merges": [],
			"master_data": {},
			"rename_logs": [],
		}
		summary = process_master_updates(old_cloud_resp)
		self.assertEqual(summary["master_failed"], 0)
		self.assertEqual(summary["snapshots_applied"], 0)

		# C. Targeted cache invalidation MUST clear permission/page caches WITHOUT wiping locks or sessions!
		lock_sentinel_key = "jk_sync:test_sentinel_lock_do_not_wipe"
		frappe.cache.set_value(lock_sentinel_key, "ALIVE", expires_in_sec=120)
		frappe.cache.set_value("has_role:Page", {"dummy": 1}, "Administrator", 300)
		self._cleanup_callbacks.append(lambda: frappe.cache.delete_value(lock_sentinel_key))

		invalidate_permission_and_ui_caches({"Page"})

		self.assertEqual(
			frappe.cache.get_value(lock_sentinel_key),
			"ALIVE",
			"Cache invalidation wiped unrelated Redis lock/session keys!",
		)
		self.assertIsNone(frappe.cache.get_value("has_role:Page", user="Administrator"))

	# ------------------------------------------------------------------
	# 11. Cloud & Branch Master Sync Monitor Dashboard APIs Smoke Check
	# ------------------------------------------------------------------
	def test_11_master_dashboard_apis_smoke_check(self):
		cloud_data = get_cloud_master_dashboard_data()
		branch_data = get_branch_master_dashboard_data()

		for dt in ("Employee", "Shift Type", "Custom Role", "User Permission", "Workspace", "Page", "Dashboard"):
			self.assertIn(dt, cloud_data["filter_options"]["doctypes"])
			self.assertIn(dt, branch_data["filter_options"]["doctypes"])
			self.assertIn(dt, MASTER_MONITOR_DOCTYPES)

		branch_inv_dts = {row["doctype"] for row in branch_data["local_inventory"]}
		for dt in ("Employee", "Shift Type", "Custom Role", "User Permission", "Workspace"):
			self.assertIn(dt, branch_inv_dts)

	# ------------------------------------------------------------------
	# 12. Full End-to-End poll_master_data() HTTP Mock + Cloud Skip Guard
	# ------------------------------------------------------------------
	def test_12_poll_master_data_end_to_end_http_mock_and_loop_safety(self):
		from unittest.mock import patch

		from jk_sync.sync.master_data import poll_master_data

		# Snapshot original Branch Sync Config fields + __Auth secret
		orig_cfg_rows = frappe.db.sql(
			"SELECT `field`, `value` FROM `tabSingles` WHERE `doctype` = 'Branch Sync Config'",
			as_dict=True,
		)
		orig_auth_rows = frappe.db.sql(
			"SELECT `doctype`, `name`, `fieldname`, `password`, `encrypted` FROM `__Auth` "
			"WHERE `doctype` = 'Branch Sync Config' AND `name` = 'Branch Sync Config'",
			as_dict=True,
		)

		def _restore_branch_cfg():
			frappe.db.sql("DELETE FROM `tabSingles` WHERE `doctype` = 'Branch Sync Config'")
			for r in orig_cfg_rows:
				frappe.db.sql(
					"INSERT INTO `tabSingles` (`doctype`, `field`, `value`) VALUES ('Branch Sync Config', %s, %s)",
					(r["field"], r["value"]),
				)
			frappe.db.sql(
				"DELETE FROM `__Auth` WHERE `doctype` = 'Branch Sync Config' AND `name` = 'Branch Sync Config'"
			)
			for a in orig_auth_rows:
				frappe.db.sql(
					"INSERT INTO `__Auth` (`doctype`, `name`, `fieldname`, `password`, `encrypted`) "
					"VALUES (%s, %s, %s, %s, %s)",
					(a["doctype"], a["name"], a["fieldname"], a["password"], a["encrypted"]),
				)
			try:
				frappe.db.sql("DELETE FROM `jk_sync_master_poll_log` WHERE `branch_id` = 'TEST-MASTER-BR'")
				frappe.db.sql("DELETE FROM `jk_sync_master_apply_log` WHERE `branch_id` = 'TEST-MASTER-BR'")
			except Exception:
				pass

		self._cleanup_callbacks.append(_restore_branch_cfg)

		cfg = frappe.get_single("Branch Sync Config")
		cfg.is_cloud = 1
		cfg.save(ignore_permissions=True)
		skip_res = poll_master_data()
		self.assertEqual(skip_res["status"], "SKIPPED")

		# Now configure as Local Branch pointing to mocked Cloud
		cfg.is_cloud = 0
		cfg.branch_id = "TEST-MASTER-BR"
		cfg.cloud_url = "https://mock-cloud.invalid"
		cfg.api_key = "test-api-key"
		cfg.api_secret = "test-api-secret-xyz"
		cfg.last_master_data_sync = "2099-01-01 00:00:00"
		cfg.save(ignore_permissions=True)

		frappe.db.sql(
			"DELETE FROM `tabDefaultValue` WHERE `defkey` = %s AND `parent` = '__default'",
			(BOOTSTRAP_CURSOR_DEFAULT_KEY,),
		)
		frappe.cache_manager.clear_defaults_cache("__default")

		captured_requests = []

		def _fake_post(url, data=None, headers=None, timeout=60):
			parsed_body = json.loads(data)
			captured_requests.append({"url": url, "headers": dict(headers or {}), "body": parsed_body})
			frappe.request = type(
				"MockReq",
				(),
				{
					"headers": dict(headers or {}),
					"get_data": staticmethod(lambda: data.encode("utf-8") if isinstance(data, str) else data),
				},
			)()
			cloud_out = _wire_roundtrip(get_master_updates())
			return type(
				"MockResp",
				(),
				{"status_code": 200, "json": staticmethod(lambda: {"message": cloud_out})},
			)()

		with patch("jk_sync.sync.master_data.requests.post", side_effect=_fake_post):
			poll1 = poll_master_data()
			self.assertEqual(poll1["status"], "SUCCESS")
			self.assertGreaterEqual(len(captured_requests), 1)
			req1 = captured_requests[0]
			self.assertTrue(req1["body"].get("supports_authoritative_snapshots"))
			self.assertIn("Custom DocPerm", req1["body"].get("snapshot_hashes", {}))
			self.assertIn("Custom Role", req1["body"].get("snapshot_hashes", {}))
			self.assertIn("Employee", req1["body"].get("bootstrap_cursors", {}))
			self.assertTrue(req1["headers"].get("X-Signature"))

			# Poll #2 must send empty bootstrap_cursors and sync 0 records cleanly!
			captured_requests.clear()
			poll2 = poll_master_data()
			self.assertEqual(poll2["status"], "SUCCESS")
			self.assertEqual(len(captured_requests), 1)
			self.assertEqual(captured_requests[0]["body"].get("bootstrap_cursors"), {})
			self.assertIn("Synced 0 records", poll2["message"])

	# ------------------------------------------------------------------
	# 13. Item Barcode Swap, User mobile_no/api_key Safety, Missing Child Preservation, Customer Unique
	# ------------------------------------------------------------------
	def test_13_unique_collisions_api_key_preservation_and_missing_child_safety(self):
		# A. Item Barcode UNIQUE swap (barcode moved from Item A -> Item B, B synced before A)
		ig = frappe.db.get_value("Item Group", {"is_group": 0}, "name") or frappe.db.get_value("Item Group", {}, "name")
		uom = frappe.db.get_value("UOM", {}, "name")
		item_a = frappe.get_doc({"doctype": "Item", "item_code": "_TEST_ITEM_BC_A", "item_name": "BC A", "item_group": ig, "stock_uom": uom, "barcodes": [{"barcode": "_TEST_SWAP_BC_9090"}]})
		item_a.insert(ignore_permissions=True)
		self._track("Item", item_a.name)

		item_b = frappe.get_doc({"doctype": "Item", "item_code": "_TEST_ITEM_BC_B", "item_name": "BC B", "item_group": ig, "stock_uom": uom})
		item_b.insert(ignore_permissions=True)
		self._track("Item", item_b.name)

		da = item_a.as_dict()
		db = item_b.as_dict()
		db["barcodes"] = [{"barcode": "_TEST_SWAP_BC_9090"}]
		da["barcodes"] = []
		res_bc = process_master_updates(_wire_roundtrip({"master_data": {"Item": [db, da]}}))
		self.assertEqual(res_bc["master_failed"], 0, f"Item Barcode swap failed: {res_bc}")
		self.assertEqual(frappe.db.count("Item Barcode", {"parent": item_b.name, "barcode": "_TEST_SWAP_BC_9090"}), 1)
		self.assertEqual(frappe.db.count("Item Barcode", {"parent": item_a.name}), 0)

		# B. Missing child-table key in incoming payload MUST preserve existing local child rows
		db_partial = frappe.get_doc("Item", item_b.name).as_dict()
		db_partial.pop("barcodes", None)
		res_partial = process_master_updates(_wire_roundtrip({"master_data": {"Item": [db_partial]}}))
		self.assertEqual(res_partial["master_failed"], 0)
		self.assertEqual(
			frappe.db.count("Item Barcode", {"parent": item_b.name, "barcode": "_TEST_SWAP_BC_9090"}),
			1,
			"Missing child-table key wiped existing Item Barcode row!",
		)

		# C. User mobile_no swap + api_key stripped on Cloud AND preserved locally on Branch
		u1 = frappe.get_doc({"doctype": "User", "email": "test_mob_u1@example.com", "first_name": "Mob1", "enabled": 1, "send_welcome_email": 0, "mobile_no": "+93799111222"})
		u1.insert(ignore_permissions=True)
		self._track("User", u1.name)
		frappe.db.set_value("User", u1.name, "api_key", "local_branch_key_u1", update_modified=False)

		u2 = frappe.get_doc({"doctype": "User", "email": "test_mob_u2@example.com", "first_name": "Mob2", "enabled": 1, "send_welcome_email": 0})
		u2.insert(ignore_permissions=True)
		self._track("User", u2.name)

		# Verify Cloud API strips api_key from User payload
		frappe.request = _mock_cloud_request({"last_master_data_sync": "2000-01-01 00:00:00"})
		cloud_users = _wire_roundtrip(get_master_updates())["master_data"].get("User", [])
		cloud_u1 = next((x for x in cloud_users if x["name"] == u1.name), None)
		self.assertIsNotNone(cloud_u1)
		self.assertNotIn("api_key", cloud_u1)

		# Move mobile_no from u1 -> u2 (u2 before u1) and pass a foreign api_key to prove local key preserved
		du1 = frappe.get_doc("User", u1.name).as_dict()
		du2 = frappe.get_doc("User", u2.name).as_dict()
		du2["mobile_no"] = "+93799111222"
		du1["mobile_no"] = ""
		du1["api_key"] = "foreign_cloud_key_should_not_overwrite"
		res_u = process_master_updates(_wire_roundtrip({"master_data": {"User": [du2, du1]}}))
		self.assertEqual(res_u["master_failed"], 0, f"User mobile_no swap failed: {res_u}")
		self.assertEqual(frappe.db.get_value("User", u2.name, "mobile_no"), "+93799111222")
		self.assertIsNone(frappe.db.get_value("User", u1.name, "mobile_no"))
		self.assertEqual(frappe.db.get_value("User", u1.name, "api_key"), "local_branch_key_u1")

		# D. Customer customer_sync_id swap (c2 before c1)
		cg = frappe.db.get_value("Customer Group", {"is_group": 0}, "name") or frappe.db.get_value("Customer Group", {}, "name")
		terr = frappe.db.get_value("Territory", {"is_group": 0}, "name") or frappe.db.get_value("Territory", {}, "name")
		c1 = frappe.get_doc({"doctype": "Customer", "customer_name": "_TEST_CUST_SYNC_1", "customer_group": cg, "territory": terr, "customer_sync_id": "test-sync-uuid-9001"})
		c1.insert(ignore_permissions=True)
		self._track("Customer", c1.name)
		c2 = frappe.get_doc({"doctype": "Customer", "customer_name": "_TEST_CUST_SYNC_2", "customer_group": cg, "territory": terr})
		c2.insert(ignore_permissions=True)
		self._track("Customer", c2.name)

		dc1 = c1.as_dict()
		dc2 = c2.as_dict()
		dc2["customer_sync_id"] = "test-sync-uuid-9001"
		dc1["customer_sync_id"] = ""
		res_c = process_master_updates(_wire_roundtrip({"master_data": {"Customer": [dc2, dc1]}}))
		self.assertEqual(res_c["master_failed"], 0)
		self.assertEqual(frappe.db.get_value("Customer", c2.name, "customer_sync_id"), "test-sync-uuid-9001")
		self.assertIsNone(frappe.db.get_value("Customer", c1.name, "customer_sync_id"))

	# ------------------------------------------------------------------
	# 14. Shift Type Watermark-Only No-Op Suppression & Master Dashboard Visibility
	# ------------------------------------------------------------------
	def test_14_shift_type_watermark_noop_and_dashboard_visibility(self):
		shift_name = "_Test_Shift_Noop_Sync"
		shift = frappe.get_doc(
			{
				"doctype": "Shift Type",
				"name": shift_name,
				"start_time": "08:00:00",
				"end_time": "17:00:00",
				"enable_auto_attendance": 0,
				"auto_update_last_sync": 0,
			}
		)
		shift.flags.ignore_validate = True
		shift.insert(ignore_permissions=True, set_name=shift_name)
		self._track("Shift Type", shift.name)

		# Watermark-only tick on Cloud HQ (only last_sync_of_checkin & enable_auto_attendance=1 differ)
		wm_tick = frappe.get_doc("Shift Type", shift_name).as_dict()
		wm_tick["enable_auto_attendance"] = 1
		wm_tick["last_sync_of_checkin"] = "2026-12-28 15:00:00"
		res_noop = process_master_updates(_wire_roundtrip({"master_data": {"Shift Type": [wm_tick]}}))
		self.assertEqual(res_noop["master_failed"], 0)
		self.assertEqual(res_noop["master_applied"], 0, "Watermark-only Shift Type tick should be skipped as no-op")

		# Real schedule change (end_time changed) MUST still sync and apply immediately!
		real_edit = frappe.get_doc("Shift Type", shift_name).as_dict()
		real_edit["end_time"] = "18:00:00"
		res_real = process_master_updates(_wire_roundtrip({"master_data": {"Shift Type": [real_edit]}}))
		self.assertEqual(res_real["master_failed"], 0)
		self.assertEqual(res_real["master_applied"], 1)

		# Dashboard visibility checks (Issue #9)
		cloud_data = get_cloud_master_dashboard_data()
		branch_data = get_branch_master_dashboard_data()
		self.assertIn("CEO Dashboard Access", cloud_data["filter_options"]["doctypes"])
		self.assertIn("CEO Dashboard Access", branch_data["filter_options"]["doctypes"])
		self.assertIn("authoritative_permissions", cloud_data)
		self.assertIn("authoritative_permissions", branch_data)
		self.assertIn("bootstrap_status", branch_data)

		auth_dts = {x["doctype"] for x in cloud_data["authoritative_permissions"]}
		self.assertTrue({"Custom DocPerm", "Custom Role", "User Permission"}.issubset(auth_dts))
		if frappe.db.exists("DocType", "CEO Dashboard Access"):
			self.assertIn("CEO Dashboard Access", auth_dts)

		inv_dts = {x["doctype"] for x in branch_data["local_inventory"]}
		for expected_dt in ("Custom DocPerm", "Role Profile", "Module Profile", "Page", "Dashboard", "Holiday List", "Employee", "Shift Type"):
			self.assertIn(expected_dt, inv_dts)


