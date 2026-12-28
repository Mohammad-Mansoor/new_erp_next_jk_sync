"""Canonical Master Data Sync registry, authoritative permission snapshots, and bootstrap cursors.

This module provides a single source of truth shared across:
- Cloud HQ API (`jk_sync.api.master`)
- Local Branch poller & applier (`jk_sync.sync.master_data`)
- Cloud & Branch monitoring APIs (`jk_sync.sync.master_dashboard_api`)

Design guarantees for live production safety:
1. Zero schema migrations: all state lives in existing ERPNext/Frappe tables (`tabDefaultValue`).
2. Strict rolling-upgrade backward compatibility: older branches or clouds ignore new keys safely.
3. Cryptographic integrity + MariaDB SAVEPOINT atomicity before any authoritative table replace.
4. Targeted Redis cache invalidation that NEVER wipes active user sessions or worker locks.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

import frappe
from frappe.utils import cint, now_datetime

BOOTSTRAP_CURSOR_DEFAULT_KEY = "jk_sync_master_bootstrap_cursors"
INITIAL_SYNC_CURSOR = "2000-01-01 00:00:00"
BOOTSTRAP_DONE = "DONE"

# ---------------------------------------------------------------------------
# 1. Canonical Master Data DocType Lists (Strict Dependency Order)
# ---------------------------------------------------------------------------
# Note: Biometric transactional/node-local DocTypes (Attendance Sync Config,
# Biometric Device, Biometric Punch Log, Attendance Sync Outbox/Inbox,
# Attendance Sync Run Log, Employee Checkin, Attendance, Shift Assignment,
# Cloud Branch Master) are intentionally EXCLUDED from jk_sync Master Data.
MASTER_SYNC_DOCTYPES: tuple[str, ...] = (
	# Core Roles & Profiles (before User & Permissions)
	"Role",
	"Role Profile",
	"Module Profile",
	# Legacy incremental slot kept ONLY for pre-upgrade Branches that do not
	# declare supports_authoritative_snapshots=True. Upgraded Branches receive
	# Custom DocPerm via authoritative_snapshots instead.
	"Custom DocPerm",
	# Organization & Accounting
	"Company",
	"Branch",
	"Department",
	"Designation",
	"Cost Center",
	"Account",
	"Warehouse",
	# Catalog & Pricing References
	"UOM",
	"Brand",
	"Tax Category",
	"Item Tax Template",
	"Sales Taxes and Charges Template",
	"Item Group",
	"Customer Group",
	"Territory",
	"Mode of Payment",
	"Currency",
	"Price List",
	# Users (before Employee so Employee.user_id links resolve cleanly)
	"User",
	"Notification Settings",
	# Employee & HR Master Dependencies (strict dependency order before Employee)
	"Gender",
	"Salutation",
	"Employment Type",
	"Holiday List",
	"Employee Grade",
	"Shift Type",
	"Employee",
	# Commercial & POS Masters (Sales Person links to Employee)
	"Sales Person",
	"Loyalty Program",
	"Promotional Scheme",
	"Pricing Rule",
	"Item",
	"Customer",
	"Address",
	"Contact",
	"Item Price",
	"POS Profile",
	"Print Format",
	# Desk Pages, Dashboards & Workspaces (Chart & Card before Dashboard before Workspace)
	"Page",
	"Dashboard Chart",
	"Number Card",
	"Dashboard",
	"Workspace",
)

# Newly added table-backed DocTypes that live production branches must backfill
# once without rewinding Branch Sync Config.last_master_data_sync.
BOOTSTRAP_ELIGIBLE_DOCTYPES: tuple[str, ...] = (
	"Role Profile",
	"Module Profile",
	"Gender",
	"Salutation",
	"Employment Type",
	"Holiday List",
	"Employee Grade",
	"Shift Type",
	"Employee",
	"Page",
	"Dashboard Chart",
	"Number Card",
	"Dashboard",
	"Workspace",
)

# Small permission tables that support hard-deletes, resets to defaults, or
# random hash names (where modified-timestamp polling alone misses deletions).
AUTHORITATIVE_SNAPSHOT_DOCTYPES: tuple[str, ...] = (
	"Custom DocPerm",
	"Custom Role",
	"User Permission",
)

# Single DocTypes whose child permission tables must mirror Cloud HQ authoritatively.
AUTHORITATIVE_SINGLE_DOCTYPES: tuple[str, ...] = (
	"CEO Dashboard Access",
)

# Any update to these DocTypes requires targeted permission/UI cache invalidation
# on Local Branch so Desk pages, workspaces, and role checks reflect changes immediately.
PERMISSION_CACHE_INVALIDATING_DOCTYPES: frozenset[str] = frozenset(
	{
		"Role",
		"Role Profile",
		"Module Profile",
		"Custom DocPerm",
		"Custom Role",
		"User Permission",
		"User",
		"Page",
		"Workspace",
		"Dashboard",
		"Dashboard Chart",
		"Number Card",
		"CEO Dashboard Access",
	}
)

# All DocTypes visible in Cloud & Branch Master Sync Monitor filter dropdowns
# (includes authoritative Single DocTypes like CEO Dashboard Access).
MASTER_MONITOR_DOCTYPES: tuple[str, ...] = tuple(
	dict.fromkeys((*MASTER_SYNC_DOCTYPES, *AUTHORITATIVE_SNAPSHOT_DOCTYPES, *AUTHORITATIVE_SINGLE_DOCTYPES))
)

RENAME_TRACKED_DOCTYPES: frozenset[str] = frozenset(MASTER_SYNC_DOCTYPES)

# Non-PK UNIQUE constraints that must be conflict-resolved before upsert to prevent
# MariaDB 1062 duplicate-entry failures when values are reassigned on Cloud HQ.
# Tuple entries: (fieldname, clear_to_null)
UNIQUE_CONFLICT_SPECS: dict[str, tuple[tuple[str, bool], ...]] = {
	"User": (("username", False), ("mobile_no", True)),
	"Employee": (("attendance_device_id", True),),
	"Customer": (("customer_sync_id", True), ("represents_company", True)),
	"Role Profile": (("role_profile", False),),
	"Module Profile": (("module_profile_name", False),),
	"Gender": (("gender", False),),
	"Salutation": (("salutation", False),),
	"Employment Type": (("employee_type_name", False),),
	"Holiday List": (("holiday_list_name", False),),
	"Page": (("page_name", False),),
	"Dashboard Chart": (("chart_name", False),),
	"Dashboard": (("dashboard_name", False),),
	"Workspace": (("label", False),),
}

# Child-table non-PK UNIQUE columns that must be detached from any other parent
# inside the per-document SAVEPOINT before inserting incoming child rows.
CHILD_UNIQUE_CONFLICT_SPECS: dict[str, tuple[str, ...]] = {
	"Item Barcode": ("barcode",),
}

# ---------------------------------------------------------------------------
# 2. Authoritative Snapshot & Single Schemas
# ---------------------------------------------------------------------------
_SYSTEM_SINGLE_FIELDS: frozenset[str] = frozenset(
	{
		"creation",
		"modified",
		"modified_by",
		"owner",
		"docstatus",
		"idx",
		"_user_tags",
		"_comments",
		"_assign",
		"_liked_by",
	}
)

SNAPSHOT_SCHEMAS: dict[str, dict[str, Any]] = {
	"Custom DocPerm": {
		"str_cols": ("name", "parent", "role"),
		"int_cols": (
			"if_owner",
			"permlevel",
			"select",
			"read",
			"write",
			"create",
			"delete",
			"submit",
			"cancel",
			"amend",
			"report",
			"export",
			"import",
			"share",
			"print",
			"email",
		),
		"child_roles": False,
	},
	"Custom Role": {
		"str_cols": ("name", "page", "report", "ref_doctype"),
		"int_cols": (),
		"child_roles": True,
	},
	"User Permission": {
		"str_cols": ("name", "user", "allow", "for_value", "applicable_for"),
		"int_cols": ("is_default", "apply_to_all_doctypes", "hide_descendants"),
		"child_roles": False,
	},
}

SINGLE_SCHEMAS: dict[str, dict[str, Any]] = {
	"CEO Dashboard Access": {
		"tables": {
			"tab_permissions": {
				"child_doctype": "CEO Dashboard Tab Permission",
				"str_cols": ("name", "tab", "assign_by", "role", "user"),
				"int_cols": ("enabled",),
			}
		}
	}
}


def _norm_str(val: Any) -> str | None:
	if val is None:
		return None
	s = str(val)
	return s if s != "" else None


def _norm_int(val: Any) -> int:
	return cint(val)


def _table_columns_set(doctype: str) -> set[str]:
	try:
		cols = frappe.db.get_table_columns(doctype)
		if cols:
			return set(cols)
	except Exception:
		pass
	try:
		rows = frappe.db.sql(f"SHOW COLUMNS FROM `tab{doctype}`", as_dict=True)
		return {str(r["Field"]) for r in rows}
	except Exception:
		return set()


def _canonical_json_sha256(obj: Any) -> str:
	raw = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
	return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _canonicalize_snapshot_rows(doctype: str, raw_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
	schema = SNAPSHOT_SCHEMAS[doctype]
	str_cols: tuple[str, ...] = schema["str_cols"]
	int_cols: tuple[str, ...] = schema["int_cols"]
	has_child_roles: bool = bool(schema["child_roles"])

	canonical: list[dict[str, Any]] = []
	for row in raw_rows:
		if not isinstance(row, dict):
			raise ValueError(f"Snapshot row for {doctype} must be a dict")
		entry: dict[str, Any] = {}
		for col in str_cols:
			entry[col] = _norm_str(row.get(col))
		for col in int_cols:
			entry[col] = _norm_int(row.get(col))
		if not entry.get("name"):
			raise ValueError(f"Snapshot row for {doctype} missing primary key 'name'")
		if has_child_roles:
			roles_raw = row.get("roles") or []
			if not isinstance(roles_raw, list):
				raise ValueError(f"Snapshot row for {doctype} has non-list 'roles'")
			entry["roles"] = sorted({str(r) for r in roles_raw if r not in (None, "")})
		canonical.append(entry)

	canonical.sort(key=lambda r: str(r["name"]))
	return canonical


def compute_snapshot_rows_sha256(doctype: str, rows: list[dict[str, Any]]) -> str:
	if doctype not in SNAPSHOT_SCHEMAS:
		raise ValueError(f"Unsupported authoritative snapshot DocType: {doctype}")
	canonical = _canonicalize_snapshot_rows(doctype, rows)
	return _canonical_json_sha256(canonical)


def build_authoritative_snapshot(doctype: str) -> dict[str, Any] | None:
	"""Build a deterministic, SHA-256-sealed authoritative snapshot for a permission DocType."""
	if doctype not in SNAPSHOT_SCHEMAS:
		return None
	if not frappe.db.exists("DocType", doctype):
		return None

	schema = SNAPSHOT_SCHEMAS[doctype]
	existing_cols = _table_columns_set(doctype)
	if "name" not in existing_cols:
		return None

	all_schema_cols = (*schema["str_cols"], *schema["int_cols"])
	select_cols = [c for c in all_schema_cols if c in existing_cols]
	cols_sql = ", ".join(f"`{c}`" for c in select_cols)
	db_rows = frappe.db.sql(
		f"SELECT {cols_sql} FROM `tab{doctype}` ORDER BY `name` ASC",
		as_dict=True,
	)

	if schema["child_roles"]:
		role_rows = frappe.db.sql(
			"""
			SELECT `parent`, `role`
			FROM `tabHas Role`
			WHERE `parenttype` = %s AND `parentfield` = 'roles'
			ORDER BY `parent` ASC, `role` ASC
			""",
			(doctype,),
			as_dict=True,
		)
		roles_by_parent: dict[str, list[str]] = {}
		for rr in role_rows:
			p = rr.get("parent")
			r = rr.get("role")
			if p and r:
				roles_by_parent.setdefault(str(p), []).append(str(r))
		for row in db_rows:
			row["roles"] = roles_by_parent.get(str(row["name"]), [])

	canonical_rows = _canonicalize_snapshot_rows(doctype, db_rows)
	return {
		"doctype": doctype,
		"count": len(canonical_rows),
		"sha256": _canonical_json_sha256(canonical_rows),
		"rows": canonical_rows,
	}


def compute_local_snapshot_hashes() -> dict[str, str]:
	"""Compute live SHA-256 hashes of all local authoritative snapshot tables (~2-3ms total).

	Computing hashes live from MariaDB guarantees Local Branch self-heals on the next
	poll even if `bench migrate` or local edits mutated `tabCustom DocPerm` / `tabCustom Role`.
	"""
	hashes: dict[str, str] = {}
	for dt in AUTHORITATIVE_SNAPSHOT_DOCTYPES:
		try:
			snap = build_authoritative_snapshot(dt)
			if snap is not None:
				hashes[dt] = snap["sha256"]
		except Exception:
			frappe.log_error(frappe.get_traceback(), f"Master Snapshot Hash Error ({dt})")
	return hashes


def apply_authoritative_snapshot(doctype: str, snapshot: dict[str, Any]) -> dict[str, Any]:
	"""Atomically mirror an authoritative permission table after SHA-256 integrity verification.

	Raises ValueError / RuntimeError on invalid payload or DB error (after rolling back SAVEPOINT).
	Returns metadata dict including `count` and `affected_doctypes` for targeted cache clearing.
	"""
	if doctype not in SNAPSHOT_SCHEMAS:
		raise ValueError(f"Refusing non-allowlisted authoritative snapshot DocType: {doctype}")
	if not frappe.db.exists("DocType", doctype):
		return {"applied": False, "skipped": True, "count": 0, "affected_doctypes": set()}
	if not isinstance(snapshot, dict):
		raise ValueError(f"Snapshot for {doctype} must be a dict")
	if snapshot.get("doctype") != doctype:
		raise ValueError(f"Snapshot doctype mismatch: expected {doctype}, got {snapshot.get('doctype')}")

	rows = snapshot.get("rows")
	if not isinstance(rows, list):
		raise ValueError(f"Snapshot rows for {doctype} must be a list")

	expected_count = snapshot.get("count")
	if expected_count is None or int(expected_count) != len(rows):
		raise ValueError(f"Snapshot count mismatch for {doctype}: expected {expected_count}, got {len(rows)}")

	expected_sha = str(snapshot.get("sha256") or "")
	canonical_rows = _canonicalize_snapshot_rows(doctype, rows)
	actual_sha = _canonical_json_sha256(canonical_rows)
	if not expected_sha or actual_sha != expected_sha:
		raise ValueError(
			f"Snapshot SHA-256 integrity check failed for {doctype}: expected {expected_sha[:16]}, got {actual_sha[:16]}"
		)

	schema = SNAPSHOT_SCHEMAS[doctype]
	existing_cols = _table_columns_set(doctype)
	data_cols = [c for c in (*schema["str_cols"], *schema["int_cols"]) if c in existing_cols]
	system_cols = [
		c
		for c in ("creation", "modified", "modified_by", "owner", "docstatus", "idx")
		if c in existing_cols
	]
	insert_cols = data_cols + [c for c in system_cols if c not in data_cols]
	cols_sql = ", ".join(f"`{c}`" for c in insert_cols)
	placeholders_sql = ", ".join(["%s"] * len(insert_cols))

	affected_doctypes: set[str] = {doctype}
	if doctype == "Custom DocPerm":
		old_parents = {
			str(r[0])
			for r in frappe.db.sql("SELECT DISTINCT `parent` FROM `tabCustom DocPerm` WHERE `parent` IS NOT NULL")
			if r and r[0]
		}
		new_parents = {str(r["parent"]) for r in canonical_rows if r.get("parent")}
		affected_doctypes |= old_parents | new_parents

	now_ts = now_datetime()
	savepoint_name = f"jk_sync_snap_{frappe.scrub(doctype)}"
	frappe.db.savepoint(savepoint_name)
	try:
		if schema["child_roles"]:
			# CRITICAL: strictly restrict Has Role deletion to this parenttype ONLY!
			frappe.db.sql(
				"DELETE FROM `tabHas Role` WHERE `parenttype` = %s AND `parentfield` = 'roles'",
				(doctype,),
			)
		frappe.db.sql(f"DELETE FROM `tab{doctype}`")

		for idx, row in enumerate(canonical_rows, start=1):
			vals = []
			for col in insert_cols:
				if col in ("creation", "modified"):
					vals.append(now_ts)
				elif col in ("modified_by", "owner"):
					vals.append("Administrator")
				elif col == "docstatus":
					vals.append(0)
				elif col == "idx":
					vals.append(idx)
				else:
					vals.append(row.get(col))
			frappe.db.sql(
				f"INSERT INTO `tab{doctype}` ({cols_sql}) VALUES ({placeholders_sql})",
				tuple(vals),
			)

			if schema["child_roles"]:
				parent_name = str(row["name"])
				for r_idx, role_name in enumerate(row.get("roles") or [], start=1):
					# Deterministic prefix avoids any collision with Frappe's 10-char
					# hashes owned by User / Page / Workspace / Role Profile in tabHas Role.
					digest = hashlib.sha256(f"{doctype}:{parent_name}:{r_idx}:{role_name}".encode("utf-8")).hexdigest()[:16]
					child_name = f"jkcr-{digest}"
					frappe.db.sql(
						"""
						INSERT INTO `tabHas Role` (
							`name`, `creation`, `modified`, `modified_by`, `owner`,
							`docstatus`, `idx`, `parent`, `parenttype`, `parentfield`, `role`
						) VALUES (%s, %s, %s, 'Administrator', 'Administrator', 0, %s, %s, %s, 'roles', %s)
						""",
						(child_name, now_ts, now_ts, r_idx, parent_name, doctype, role_name),
					)
	except Exception:
		frappe.db.rollback(save_point=savepoint_name)
		raise

	return {
		"applied": True,
		"skipped": False,
		"count": len(canonical_rows),
		"sha256": actual_sha,
		"affected_doctypes": affected_doctypes,
	}


# ---------------------------------------------------------------------------
# 3. Authoritative Single DocType Snapshots (e.g., CEO Dashboard Access)
# ---------------------------------------------------------------------------
def _canonicalize_single_payload(
	doctype: str,
	singles_map: dict[str, Any],
	tables_map: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
	schema = SINGLE_SCHEMAS[doctype]
	if not isinstance(singles_map, dict):
		raise ValueError(f"Single snapshot 'singles' for {doctype} must be a dict")
	if not isinstance(tables_map, dict):
		raise ValueError(f"Single snapshot 'tables' for {doctype} must be a dict")

	norm_singles: dict[str, str] = {}
	for k, v in sorted(singles_map.items()):
		k_str = str(k)
		if k_str in _SYSTEM_SINGLE_FIELDS:
			continue
		if v not in (None, ""):
			norm_singles[k_str] = str(v)

	norm_tables: dict[str, list[dict[str, Any]]] = {}
	for fieldname, tspec in sorted(schema["tables"].items()):
		raw_rows = tables_map.get(fieldname) or []
		if not isinstance(raw_rows, list):
			raise ValueError(f"Single snapshot table '{fieldname}' for {doctype} must be a list")
		rows_out: list[dict[str, Any]] = []
		for row in raw_rows:
			if not isinstance(row, dict):
				raise ValueError(f"Single snapshot child row in {doctype}.{fieldname} must be a dict")
			entry: dict[str, Any] = {}
			for col in tspec["str_cols"]:
				entry[col] = _norm_str(row.get(col))
			for col in tspec["int_cols"]:
				entry[col] = _norm_int(row.get(col))
			if not entry.get("name"):
				raise ValueError(f"Single snapshot child row in {doctype}.{fieldname} missing 'name'")
			rows_out.append(entry)
		rows_out.sort(key=lambda r: str(r["name"]))
		norm_tables[fieldname] = rows_out

	return {
		"doctype": doctype,
		"singles": norm_singles,
		"tables": norm_tables,
	}


def build_authoritative_single(doctype: str) -> dict[str, Any] | None:
	"""Build a deterministic SHA-256 snapshot for an allowlisted Single DocType."""
	if doctype not in SINGLE_SCHEMAS:
		return None
	if not frappe.db.exists("DocType", doctype):
		return None

	schema = SINGLE_SCHEMAS[doctype]
	single_rows = frappe.db.sql(
		"SELECT `field`, `value` FROM `tabSingles` WHERE `doctype` = %s",
		(doctype,),
		as_dict=True,
	)
	singles_map = {
		str(r["field"]): r.get("value")
		for r in single_rows
		if r.get("field") and str(r["field"]) not in _SYSTEM_SINGLE_FIELDS
	}

	tables_map: dict[str, list[dict[str, Any]]] = {}
	for fieldname, tspec in schema["tables"].items():
		child_dt = tspec["child_doctype"]
		if not frappe.db.exists("DocType", child_dt):
			tables_map[fieldname] = []
			continue
		existing_cols = _table_columns_set(child_dt)
		select_cols = [c for c in (*tspec["str_cols"], *tspec["int_cols"]) if c in existing_cols]
		if "name" not in select_cols:
			tables_map[fieldname] = []
			continue
		cols_sql = ", ".join(f"`{c}`" for c in select_cols)
		tables_map[fieldname] = frappe.db.sql(
			f"""
			SELECT {cols_sql}
			FROM `tab{child_dt}`
			WHERE `parent` = %s AND `parenttype` = %s AND `parentfield` = %s
			ORDER BY `name` ASC
			""",
			(doctype, doctype, fieldname),
			as_dict=True,
		)

	canonical = _canonicalize_single_payload(doctype, singles_map, tables_map)
	return {
		"doctype": doctype,
		"singles": canonical["singles"],
		"tables": canonical["tables"],
		"sha256": _canonical_json_sha256(canonical),
	}


def compute_local_single_hashes() -> dict[str, str]:
	"""Compute live SHA-256 hashes of all local allowlisted Single DocTypes."""
	hashes: dict[str, str] = {}
	for dt in AUTHORITATIVE_SINGLE_DOCTYPES:
		try:
			snap = build_authoritative_single(dt)
			if snap is not None:
				hashes[dt] = snap["sha256"]
		except Exception:
			frappe.log_error(frappe.get_traceback(), f"Master Single Hash Error ({dt})")
	return hashes


def apply_authoritative_single(doctype: str, snapshot: dict[str, Any]) -> dict[str, Any]:
	"""Atomically mirror an allowlisted Single DocType (scalars + child tables) with SHA-256 verification."""
	if doctype not in SINGLE_SCHEMAS:
		raise ValueError(f"Refusing non-allowlisted authoritative Single DocType: {doctype}")
	if not frappe.db.exists("DocType", doctype):
		return {"applied": False, "skipped": True, "count": 0, "affected_doctypes": set()}
	if not isinstance(snapshot, dict):
		raise ValueError(f"Single snapshot for {doctype} must be a dict")
	if snapshot.get("doctype") != doctype:
		raise ValueError(f"Single snapshot doctype mismatch: expected {doctype}, got {snapshot.get('doctype')}")

	expected_sha = str(snapshot.get("sha256") or "")
	canonical = _canonicalize_single_payload(
		doctype,
		snapshot.get("singles") or {},
		snapshot.get("tables") or {},
	)
	actual_sha = _canonical_json_sha256(canonical)
	if not expected_sha or actual_sha != expected_sha:
		raise ValueError(
			f"Single snapshot SHA-256 mismatch for {doctype}: expected {expected_sha[:16]}, got {actual_sha[:16]}"
		)

	schema = SINGLE_SCHEMAS[doctype]
	now_ts = now_datetime()
	savepoint_name = f"jk_sync_single_{frappe.scrub(doctype)}"
	total_rows = 0

	frappe.db.savepoint(savepoint_name)
	try:
		# Replace non-system scalar values in tabSingles
		sys_placeholders = ", ".join(["%s"] * len(_SYSTEM_SINGLE_FIELDS))
		frappe.db.sql(
			f"DELETE FROM `tabSingles` WHERE `doctype` = %s AND `field` NOT IN ({sys_placeholders})",
			(doctype, *sorted(_SYSTEM_SINGLE_FIELDS)),
		)
		for field, val in canonical["singles"].items():
			frappe.db.sql(
				"INSERT INTO `tabSingles` (`doctype`, `field`, `value`) VALUES (%s, %s, %s)",
				(doctype, field, val),
			)
		# Keep modified marker updated in tabSingles
		frappe.db.sql(
			"DELETE FROM `tabSingles` WHERE `doctype` = %s AND `field` IN ('modified', 'modified_by')",
			(doctype,),
		)
		frappe.db.sql(
			"INSERT INTO `tabSingles` (`doctype`, `field`, `value`) VALUES (%s, 'modified', %s), (%s, 'modified_by', 'Administrator')",
			(doctype, str(now_ts), doctype),
		)

		# Replace child tables strictly scoped to parent/parenttype/parentfield
		for fieldname, tspec in schema["tables"].items():
			child_dt = tspec["child_doctype"]
			if not frappe.db.exists("DocType", child_dt):
				continue
			frappe.db.sql(
				f"DELETE FROM `tab{child_dt}` WHERE `parent` = %s AND `parenttype` = %s AND `parentfield` = %s",
				(doctype, doctype, fieldname),
			)
			existing_cols = _table_columns_set(child_dt)
			data_cols = [c for c in (*tspec["str_cols"], *tspec["int_cols"]) if c in existing_cols]
			sys_cols = [
				c
				for c in ("creation", "modified", "modified_by", "owner", "docstatus", "idx", "parent", "parenttype", "parentfield")
				if c in existing_cols
			]
			insert_cols = data_cols + [c for c in sys_cols if c not in data_cols]
			cols_sql = ", ".join(f"`{c}`" for c in insert_cols)
			placeholders_sql = ", ".join(["%s"] * len(insert_cols))

			child_rows = canonical["tables"].get(fieldname) or []
			for idx, row in enumerate(child_rows, start=1):
				vals = []
				for col in insert_cols:
					if col in ("creation", "modified"):
						vals.append(now_ts)
					elif col in ("modified_by", "owner"):
						vals.append("Administrator")
					elif col == "docstatus":
						vals.append(0)
					elif col == "idx":
						vals.append(idx)
					elif col == "parent":
						vals.append(doctype)
					elif col == "parenttype":
						vals.append(doctype)
					elif col == "parentfield":
						vals.append(fieldname)
					else:
						vals.append(row.get(col))
				frappe.db.sql(
					f"INSERT INTO `tab{child_dt}` ({cols_sql}) VALUES ({placeholders_sql})",
					tuple(vals),
				)
				total_rows += 1
	except Exception:
		frappe.db.rollback(save_point=savepoint_name)
		raise

	return {
		"applied": True,
		"skipped": False,
		"count": total_rows,
		"sha256": actual_sha,
		"affected_doctypes": {doctype},
	}


# ---------------------------------------------------------------------------
# 4. Per-DocType Bootstrap Cursors (Zero-Migration tabDefaultValue State)
# ---------------------------------------------------------------------------
def _load_bootstrap_state() -> dict[str, str]:
	try:
		rows = frappe.db.sql(
			"""
			SELECT `defvalue`
			FROM `tabDefaultValue`
			WHERE `defkey` = %s AND `parent` = '__default'
			ORDER BY `modified` DESC
			LIMIT 1
			""",
			(BOOTSTRAP_CURSOR_DEFAULT_KEY,),
		)
		raw = rows[0][0] if rows else None
		if not raw:
			return {}
		parsed = json.loads(raw) if isinstance(raw, str) else raw
		if isinstance(parsed, dict):
			return {str(k): str(v) for k, v in parsed.items() if k in BOOTSTRAP_ELIGIBLE_DOCTYPES}
	except Exception:
		pass
	return {}


def get_pending_bootstrap_cursors() -> dict[str, str]:
	"""Return {doctype: cursor} ONLY for newly introduced DocTypes not yet backfilled."""
	state = _load_bootstrap_state()
	pending: dict[str, str] = {}
	for dt in BOOTSTRAP_ELIGIBLE_DOCTYPES:
		if not frappe.db.exists("DocType", dt):
			continue
		cur = state.get(dt)
		if cur != BOOTSTRAP_DONE:
			pending[dt] = cur or INITIAL_SYNC_CURSOR
	return pending


def save_bootstrap_cursors(
	updates: dict[str, str] | None,
	failed_doctypes: set[str] | None = None,
) -> dict[str, str]:
	"""Advance per-DocType bootstrap cursors ONLY for DocTypes with zero errors in this batch."""
	if not updates or not isinstance(updates, dict):
		return _load_bootstrap_state()

	failed = failed_doctypes or set()
	state = _load_bootstrap_state()
	changed = False

	for dt, next_cur in updates.items():
		if dt not in BOOTSTRAP_ELIGIBLE_DOCTYPES:
			continue
		if dt in failed:
			continue
		next_val = str(next_cur or "").strip()
		if not next_val:
			continue
		if state.get(dt) != next_val:
			state[dt] = next_val
			changed = True

	if changed:
		frappe.db.set_default(BOOTSTRAP_CURSOR_DEFAULT_KEY, json.dumps(state, sort_keys=True))
	return state


def get_authoritative_permissions_summary() -> list[dict[str, Any]]:
	"""Return read-only live row counts and SHA-256 fingerprints for authoritative permission mirrors."""
	items: list[dict[str, Any]] = []
	for dt in AUTHORITATIVE_SNAPSHOT_DOCTYPES:
		try:
			snap = build_authoritative_snapshot(dt)
			if snap is not None:
				sha = str(snap.get("sha256") or "")
				items.append(
					{
						"doctype": dt,
						"kind": "SNAPSHOT",
						"count": int(snap.get("count") or 0),
						"sha256": sha,
						"short_sha256": sha[:12],
					}
				)
		except Exception:
			continue

	for dt in AUTHORITATIVE_SINGLE_DOCTYPES:
		try:
			snap = build_authoritative_single(dt)
			if snap is not None:
				sha = str(snap.get("sha256") or "")
				row_cnt = sum(len(rows) for rows in (snap.get("tables") or {}).values())
				items.append(
					{
						"doctype": dt,
						"kind": "SINGLE",
						"count": int(row_cnt),
						"sha256": sha,
						"short_sha256": sha[:12],
					}
				)
		except Exception:
			continue

	return items


def get_bootstrap_progress_summary() -> dict[str, Any]:
	"""Return Branch one-time backfill status for newly added Master Data DocTypes."""
	state = _load_bootstrap_state()
	installed = [dt for dt in BOOTSTRAP_ELIGIBLE_DOCTYPES if frappe.db.exists("DocType", dt)]
	completed = [dt for dt in installed if state.get(dt) == BOOTSTRAP_DONE]
	pending = [dt for dt in installed if state.get(dt) != BOOTSTRAP_DONE]
	return {
		"total_eligible": len(installed),
		"completed_count": len(completed),
		"pending_count": len(pending),
		"is_complete": len(pending) == 0,
		"completed_doctypes": completed,
		"pending_doctypes": pending,
	}


# ---------------------------------------------------------------------------
# 5. Targeted Cache Invalidation (Session-Safe & Lock-Safe)
# ---------------------------------------------------------------------------
def invalidate_permission_and_ui_caches(affected_doctypes: set[str] | None = None) -> None:
	"""Invalidate Frappe permission, page/report role, workspace, and bootinfo caches.

	CRITICAL SAFETY GUARANTEE:
	Never calls global `frappe.clear_cache()` (no arguments), which sweeps ALL site
	Redis keys including active POS sessions, `jk_sync` locks/heartbeats, and
	`jahan_kodak` biometric attendance locks.
	"""
	import frappe.cache_manager as cm
	import frappe.utils.caching

	user_scoped_keys = (
		"bootinfo",
		"roles",
		"user_doc",
		"user_permissions",
		"user_perm_can_read",
		"has_role:Page",
		"has_role:Report",
		"desk_sidebar_items",
		"desktop_icons",
		"home_page",
		"portal_menu_items",
	)
	for key in user_scoped_keys:
		try:
			# Clears Redis hash keys like `<db>|bootinfo` and `<db>|roles`
			frappe.cache.delete_key(key)
		except Exception:
			pass
		try:
			# Clears per-user string keys like `<db>|user:<email>:has_role:Page`
			# (used by frappe.boot.get_user_pages_or_reports with a 6-hour TTL)
			frappe.cache.delete_keys(f"user:*:{key}")
		except Exception:
			pass

	for dt in sorted(affected_doctypes or set()):
		try:
			cm.clear_doctype_cache(dt)
		except Exception:
			pass

	try:
		frappe.reset_metadata_version()
	except Exception:
		pass

	try:
		frappe.utils.caching._SITE_CACHE.clear()
	except Exception:
		pass

	try:
		frappe.local.role_permissions = {}
	except Exception:
		pass

	try:
		if hasattr(frappe.local, "request_cache"):
			frappe.local.request_cache.clear()
	except Exception:
		pass
