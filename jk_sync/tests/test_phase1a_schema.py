"""Phase 1A & 1A.1 verification tests for Sync v2 schema, sequence, payload, fixtures, and transaction safety."""

from __future__ import annotations

import importlib
import json
import os
import uuid

import frappe
from frappe.tests.utils import FrappeTestCase

from jk_sync.db.schema import (
	LEGACY_MIGRATED_CUSTOM_FIELDS,
	LEGACY_MIGRATED_PROPERTY_SETTERS,
	MIN_SEQUENCE_START,
	OUTBOX_SEQUENCE_NAME,
	RAW_TABLE_NAMES,
	ensure_sync_v2_schema,
)
from jk_sync.jahan_kodak_sync.doctype.branch_sync_inbox.branch_sync_inbox import (
	INBOX_COMPOSITE_INDEXES,
)
from jk_sync.jahan_kodak_sync.doctype.branch_sync_outbox.branch_sync_outbox import (
	OUTBOX_COMPOSITE_INDEXES,
)
from jk_sync.sync.outbox import enqueue_event


class TestPhase1ASchema(FrappeTestCase):
	def setUp(self) -> None:
		self._outbox_ids: list[str] = []
		self._inbox_ids: list[str] = []
		self._dep_event_ids: list[str] = []
		self._anchor_keys: list[str] = []
		self._recompute_ids: list[str] = []

	def tearDown(self) -> None:
		if self._recompute_ids:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` IN %s",
				(tuple(self._recompute_ids),),
			)
		if self._dep_event_ids:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dependency` WHERE `event_id` IN %s",
				(tuple(self._dep_event_ids),),
			)
		if self._anchor_keys:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` IN %s",
				(tuple(self._anchor_keys),),
			)
		if self._outbox_ids:
			frappe.db.sql(
				"DELETE FROM `tabBranch Sync Outbox` WHERE `name` IN %s",
				(tuple(self._outbox_ids),),
			)
		if self._inbox_ids:
			frappe.db.sql(
				"DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s",
				(tuple(self._inbox_ids),),
			)
		frappe.db.commit()

	def _get_index_columns(self, table_name: str, index_name: str) -> list[str]:
		rows = frappe.db.sql(
			"""
			SELECT COLUMN_NAME
			FROM information_schema.STATISTICS
			WHERE TABLE_SCHEMA = DATABASE()
				AND TABLE_NAME = %s
				AND INDEX_NAME = %s
			ORDER BY SEQ_IN_INDEX ASC
			""",
			(table_name, index_name),
		)
		return [row[0] for row in rows]

	def test_raw_tables_and_engines_exist(self) -> None:
		rows = frappe.db.sql(
			"""
			SELECT TABLE_NAME, ENGINE, ROW_FORMAT, TABLE_COLLATION
			FROM information_schema.TABLES
			WHERE TABLE_SCHEMA = DATABASE()
				AND TABLE_NAME IN %s
			""",
			(RAW_TABLE_NAMES,),
			as_dict=True,
		)
		found = {row["TABLE_NAME"]: row for row in rows}
		self.assertEqual(set(found.keys()), set(RAW_TABLE_NAMES))
		for name, info in found.items():
			self.assertEqual(info["ENGINE"], "InnoDB", msg=f"{name} must use InnoDB")
			self.assertEqual(info["ROW_FORMAT"], "Dynamic", msg=f"{name} must use ROW_FORMAT=DYNAMIC")
			self.assertEqual(
				info["TABLE_COLLATION"],
				"utf8mb4_unicode_ci",
				msg=f"{name} must use utf8mb4_unicode_ci",
			)

		# Single-warehouse Option 2A: deprecated multi-warehouse lane table must NOT exist
		deprecated = frappe.db.sql(
			"""
			SELECT 1
			FROM information_schema.TABLES
			WHERE TABLE_SCHEMA = DATABASE()
				AND TABLE_NAME = 'jk_sync_stage3_event_lane'
			"""
		)
		self.assertFalse(deprecated)

	def test_doctype_fields_and_composite_indexes(self) -> None:
		outbox_meta = frappe.get_meta("Branch Sync Outbox")
		inbox_meta = frappe.get_meta("Branch Sync Inbox")
		config_meta = frappe.get_meta("Branch Sync Config")

		for fieldname in (
			"seq_id",
			"source_doctype",
			"source_docname",
			"business_key",
			"cloud_status",
			"depends_on",
			"depends_on_json",
			"pos_opening_entry",
			"merge_log_posting_date",
			"merge_log_posting_time",
			"retry_count",
			"next_retry_at",
			"lease_expires_at",
			"fence_version",
			"sent_at",
			"completed_at",
			"cloud_docname",
			"consolidated_sales_invoice",
			"migrated_v2",
		):
			self.assertIsNotNone(outbox_meta.get_field(fieldname), msg=f"Missing Outbox field: {fieldname}")

		for fieldname in (
			"branch_seq_id",
			"event_type",
			"source_doctype",
			"source_docname",
			"owner_user",
			"stage2_priority",
			"unmet_stage2_deps",
			"unmet_stage3_deps",
			"authoritative_warehouse",
			"stage3_group_key",
			"warehouses_verified",
			"posting_datetime",
			"merge_log_posting_date",
			"merge_log_posting_time",
			"failed_stage",
			"resume_status",
			"blocked_reason_summary",
			"retry_count",
			"next_retry_at",
			"locked_by",
			"claim_token",
			"locked_at",
			"lease_expires_at",
			"fence_version",
			"payload",
			"payload_pruned_at",
			"remote_doctype",
			"remote_docname",
			"consolidated_sales_invoice",
			"error_log",
			"processed_at",
			"migrated_v2",
			"awaiting_legacy_payload",
			"legacy_hash_missing",
		):
			self.assertIsNotNone(inbox_meta.get_field(fieldname), msg=f"Missing Inbox field: {fieldname}")

		for fieldname in (
			"sync_v2_enabled",
			"batch_size",
			"last_status_cursor",
			"inbox_payload_retention_days",
			"status_change_retention_days",
		):
			self.assertIsNotNone(config_meta.get_field(fieldname), msg=f"Missing Config field: {fieldname}")

		# Verify Branch Sync Config feature flag defaults safely off and v2 defaults are populated
		config = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(config.get("sync_v2_enabled") or 0), 0)
		self.assertEqual(int(config.get("batch_size")), 100)
		self.assertEqual(int(config.get("last_status_cursor")), 0)
		self.assertEqual(int(config.get("inbox_payload_retention_days")), 45)
		self.assertEqual(int(config.get("status_change_retention_days")), 30)

		# Verify composite indexes exist with exact column ordering
		for index_name, expected_cols in OUTBOX_COMPOSITE_INDEXES:
			self.assertEqual(
				self._get_index_columns("tabBranch Sync Outbox", index_name),
				list(expected_cols),
				msg=f"Outbox index mismatch: {index_name}",
			)

		for index_name, expected_cols in INBOX_COMPOSITE_INDEXES:
			self.assertEqual(
				self._get_index_columns("tabBranch Sync Inbox", index_name),
				list(expected_cols),
				msg=f"Inbox index mismatch: {index_name}",
			)

	def test_legacy_custom_fields_and_property_setter_removed(self) -> None:
		remaining_cf = frappe.db.sql(
			"SELECT name FROM `tabCustom Field` WHERE name IN %s",
			(LEGACY_MIGRATED_CUSTOM_FIELDS,),
		)
		self.assertEqual(remaining_cf, ())

		remaining_ps = frappe.db.sql(
			"SELECT name FROM `tabProperty Setter` WHERE name IN %s",
			(LEGACY_MIGRATED_PROPERTY_SETTERS,),
		)
		self.assertEqual(remaining_ps, ())

	def test_pos_invoice_custom_opening_entry_field(self) -> None:
		cf = frappe.db.get_value(
			"Custom Field",
			"POS Invoice-custom_pos_opening_entry",
			["dt", "fieldname", "fieldtype", "options", "read_only", "no_copy", "search_index", "module"],
			as_dict=True,
		)
		self.assertIsNotNone(cf)
		self.assertEqual(cf["dt"], "POS Invoice")
		self.assertEqual(cf["fieldtype"], "Link")
		self.assertEqual(cf["options"], "POS Opening Entry")
		self.assertEqual(int(cf["read_only"]), 1)
		self.assertEqual(int(cf["no_copy"]), 1)
		self.assertEqual(int(cf["search_index"]), 1)
		self.assertEqual(cf["module"], "Jahan Kodak Sync")
		self.assertTrue(frappe.db.has_column("POS Invoice", "custom_pos_opening_entry"))

	def test_sequence_monotonicity_and_schema_idempotency(self) -> None:
		seq_meta = frappe.db.sql(f"SELECT * FROM `{OUTBOX_SEQUENCE_NAME}`", as_dict=True)[0]
		self.assertGreaterEqual(int(seq_meta["start_value"]), MIN_SEQUENCE_START)
		self.assertEqual(int(seq_meta["increment"]), 1)
		self.assertEqual(int(seq_meta["cache_size"]), 0)
		self.assertEqual(int(seq_meta["cycle_option"]), 0)

		val1 = int(frappe.db.sql(f"SELECT NEXT VALUE FOR `{OUTBOX_SEQUENCE_NAME}`")[0][0])
		val2 = int(frappe.db.sql(f"SELECT NEXT VALUE FOR `{OUTBOX_SEQUENCE_NAME}`")[0][0])
		self.assertEqual(val2, val1 + 1)

		before_dlq_lock = frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dlq_runner_lock`")[0][0]
		before_s3 = frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage3_group`")[0][0]

		ensure_sync_v2_schema()

		val3 = int(frappe.db.sql(f"SELECT NEXT VALUE FOR `{OUTBOX_SEQUENCE_NAME}`")[0][0])
		self.assertEqual(val3, val2 + 1)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dlq_runner_lock`")[0][0],
			before_dlq_lock,
		)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage3_group`")[0][0],
			before_s3,
		)

	def test_multibranch_sequence_independence_and_index_scoping(self) -> None:
		# Six independent branch servers sending overlapping local sequence numbers concurrently
		# must never collide on Cloud Inbox. Uniqueness is branch-scoped via composite
		# UNIQUE KEY uq_inbox_branch_seq (branch_id, branch_seq_id), never single-column on branch_seq_id.
		unique_rows = frappe.db.sql(
			"""
			SELECT INDEX_NAME, COLUMN_NAME, SEQ_IN_INDEX
			FROM information_schema.STATISTICS
			WHERE TABLE_SCHEMA = DATABASE()
				AND TABLE_NAME = 'tabBranch Sync Inbox'
				AND INDEX_NAME IN (
					SELECT INDEX_NAME
					FROM information_schema.STATISTICS
					WHERE TABLE_SCHEMA = DATABASE()
						AND TABLE_NAME = 'tabBranch Sync Inbox'
						AND COLUMN_NAME = 'branch_seq_id'
						AND NON_UNIQUE = 0
				)
			ORDER BY INDEX_NAME, SEQ_IN_INDEX
			""",
			as_dict=True,
		)
		by_index: dict[str, list[str]] = {}
		for row in unique_rows:
			by_index.setdefault(row["INDEX_NAME"], []).append(row["COLUMN_NAME"])
		self.assertEqual(by_index, {"uq_inbox_branch_seq": ["branch_id", "branch_seq_id"]})

		created_ids: list[str] = []
		for branch_num in range(1, 7):
			branch_id = f"BR0{branch_num}"
			for seq_val in (1_000_000, 1_000_001):
				event_id = f"TEST-MB-{branch_id}-{seq_val}-{uuid.uuid4().hex[:8]}"
				self._inbox_ids.append(event_id)
				created_ids.append(event_id)
				doc = frappe.get_doc(
					{
						"doctype": "Branch Sync Inbox",
						"event_id": event_id,
						"branch_id": branch_id,
						"branch_seq_id": seq_val,
						"event_type": "POS Invoice",
						"payload_hash": f"hash-{event_id}",
					}
				)
				doc.insert(ignore_permissions=True)

		inserted_count = frappe.db.sql(
			"SELECT COUNT(*) FROM `tabBranch Sync Inbox` WHERE name IN %s",
			(tuple(created_ids),),
		)[0][0]
		self.assertEqual(int(inserted_count), 12)

		# Duplicate (branch_id, branch_seq_id) for the SAME branch with a different event_id must fail
		same_branch_dup_id = f"TEST-MB-DUPSEQ-{uuid.uuid4().hex[:8]}"
		self._inbox_ids.append(same_branch_dup_id)
		with self.assertRaises(frappe.exceptions.UniqueValidationError) as dup_cm:
			frappe.get_doc(
				{
					"doctype": "Branch Sync Inbox",
					"event_id": same_branch_dup_id,
					"branch_id": "BR01",
					"branch_seq_id": 1_000_000,
					"event_type": "POS Invoice",
					"payload_hash": "hash-dup-seq",
				}
			).insert(ignore_permissions=True)
		self.assertIn("uq_inbox_branch_seq", str(dup_cm.exception))

		# Multiple legacy NULL branch_seq_id rows for the SAME branch must remain allowed
		for idx in range(2):
			legacy_id = f"TEST-MB-LEGNULL-{idx}-{uuid.uuid4().hex[:8]}"
			self._inbox_ids.append(legacy_id)
			frappe.get_doc(
				{
					"doctype": "Branch Sync Inbox",
					"event_id": legacy_id,
					"branch_id": "BR01",
					"event_type": "POS Invoice",
					"payload_hash": f"hash-leg-{idx}",
				}
			).insert(ignore_permissions=True)
			self.assertIsNone(frappe.db.get_value("Branch Sync Inbox", legacy_id, "branch_seq_id"))

		# Duplicate event_id across branches must be rejected regardless of branch_seq_id
		dup_event_id = created_ids[0]
		with self.assertRaises(frappe.exceptions.DuplicateEntryError):
			frappe.get_doc(
				{
					"doctype": "Branch Sync Inbox",
					"event_id": dup_event_id,
					"branch_id": "BR99",
					"branch_seq_id": 2_000_000,
					"event_type": "POS Invoice",
					"payload_hash": "different-hash",
				}
			).insert(ignore_permissions=True)

		# Verify branch_seq_id is strictly scoped by branch_id in both Stage 2 and Stage 3 indexes
		s2_cols = self._get_index_columns("tabBranch Sync Inbox", "idx_inbox_s2_claim")
		self.assertEqual(s2_cols[0], "branch_id")
		self.assertLess(s2_cols.index("branch_id"), s2_cols.index("branch_seq_id"))

		s3_cols = self._get_index_columns("tabBranch Sync Inbox", "idx_inbox_s3_claim")
		self.assertIn("branch_id", s3_cols)
		self.assertLess(s3_cols.index("branch_id"), s3_cols.index("branch_seq_id"))

	def test_outbox_nullable_unique_seq_id_and_payload_compatibility(self) -> None:
		# Verify upgraded Outbox.payload matches fresh Long Text installs (no JSON CHECK, utf8mb4_unicode_ci)
		check_rows = frappe.db.sql(
			"""
			SELECT CONSTRAINT_NAME
			FROM information_schema.CHECK_CONSTRAINTS
			WHERE CONSTRAINT_SCHEMA = DATABASE()
				AND TABLE_NAME = 'tabBranch Sync Outbox'
				AND CONSTRAINT_NAME = 'payload'
			"""
		)
		self.assertEqual(check_rows, ())

		col_info = frappe.db.sql(
			"""
			SELECT DATA_TYPE, COLLATION_NAME, IS_NULLABLE
			FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA = DATABASE()
				AND TABLE_NAME = 'tabBranch Sync Outbox'
				AND COLUMN_NAME = 'payload'
			""",
			as_dict=True,
		)[0]
		self.assertEqual(col_info["DATA_TYPE"], "longtext")
		self.assertEqual(col_info["COLLATION_NAME"], "utf8mb4_unicode_ci")
		self.assertEqual(col_info["IS_NULLABLE"], "YES")

		# Multiple NULL seq_id rows must be allowed (legacy Outbox compatibility)
		e1 = enqueue_event("POS Invoice", {"test": 1}, depends_on=["DEP-A"])
		e2 = enqueue_event("POS Invoice", {"test": 2})
		self._outbox_ids.extend([e1, e2])

		seq1, dep1 = frappe.db.get_value("Branch Sync Outbox", e1, ["seq_id", "depends_on"])
		seq2 = frappe.db.get_value("Branch Sync Outbox", e2, "seq_id")
		self.assertIsNone(seq1)
		self.assertIsNone(seq2)
		self.assertEqual(dep1, '["DEP-A"]')

		# Valid JSON, NULL, empty string, and omitted payload must all work consistently
		for case_label, payload_value in (
			("valid_json", '{"ok": true}'),
			("null_val", None),
			("empty_str", ""),
			("omitted", "__OMIT__"),
		):
			eid = f"TEST-PAY-{case_label}-{uuid.uuid4().hex[:8]}"
			self._outbox_ids.append(eid)
			doc_dict = {
				"doctype": "Branch Sync Outbox",
				"event_id": eid,
				"event_type": "POS Invoice",
			}
			if payload_value != "__OMIT__":
				doc_dict["payload"] = payload_value
			doc = frappe.get_doc(doc_dict)
			doc.insert(ignore_permissions=True)
			stored = frappe.db.get_value("Branch Sync Outbox", eid, "payload")
			if payload_value in (None, "__OMIT__"):
				self.assertIsNone(stored, msg=f"Case {case_label} expected None")
			else:
				self.assertEqual(stored, payload_value, msg=f"Case {case_label} mismatch")

		# Payload retention pruning (setting payload = NULL) must succeed
		frappe.db.sql(
			"UPDATE `tabBranch Sync Outbox` SET `payload` = NULL WHERE `name` = %s",
			(e1,),
		)
		self.assertIsNone(frappe.db.get_value("Branch Sync Outbox", e1, "payload"))

		# Duplicate non-NULL seq_id must be rejected by UNIQUE KEY seq_id
		seq_val = int(frappe.db.sql(f"SELECT NEXT VALUE FOR `{OUTBOX_SEQUENCE_NAME}`")[0][0])
		frappe.db.sql(
			"UPDATE `tabBranch Sync Outbox` SET `seq_id` = %s WHERE `name` = %s",
			(seq_val, e1),
		)
		with self.assertRaises(Exception):
			frappe.db.sql(
				"UPDATE `tabBranch Sync Outbox` SET `seq_id` = %s WHERE `name` = %s",
				(seq_val, e2),
			)

	def test_legacy_inbox_status_compatibility(self) -> None:
		# 1. Raw SQL insert matching legacy jk_sync/api/receiver.py
		raw_event_id = f"TEST-LEGACY-RAW-{uuid.uuid4().hex[:10]}"
		claim_token = str(uuid.uuid4())
		self._inbox_ids.append(raw_event_id)

		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox`
			(name, event_id, payload_hash, branch_id, status, claim_token, locked_at, creation, modified)
			VALUES (%s, %s, %s, %s, 'PROCESSING', %s, NOW(), NOW(), NOW())
			""",
			(raw_event_id, raw_event_id, "abc123hash", "BR01", claim_token),
		)
		row = frappe.db.get_value(
			"Branch Sync Inbox",
			raw_event_id,
			["status", "claim_token", "locked_at", "unmet_stage2_deps", "unmet_stage3_deps", "fence_version"],
			as_dict=True,
		)
		self.assertEqual(row["status"], "PROCESSING")
		self.assertEqual(row["claim_token"], claim_token)
		self.assertIsNotNone(row["locked_at"])
		self.assertEqual(int(row["unmet_stage2_deps"]), 0)
		self.assertEqual(int(row["unmet_stage3_deps"]), 0)
		self.assertEqual(int(row["fence_version"]), 0)

		# 2. ORM inserts with explicit legacy statuses must all succeed
		for legacy_status in ("PROCESSING", "PROCESSED", "FAILED"):
			eid = f"TEST-LEGACY-ORM-{legacy_status}-{uuid.uuid4().hex[:8]}"
			self._inbox_ids.append(eid)
			doc = frappe.get_doc(
				{
					"doctype": "Branch Sync Inbox",
					"event_id": eid,
					"payload_hash": f"h-{eid}",
					"branch_id": "BR01",
					"status": legacy_status,
					"claim_token": str(uuid.uuid4()),
				}
			)
			doc.insert(ignore_permissions=True)
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), legacy_status)

		# 3. ORM insert omitting status must default cleanly to RECEIVED (Sync v2 Stage 1)
		default_eid = f"TEST-DEFAULT-STATUS-{uuid.uuid4().hex[:10]}"
		self._inbox_ids.append(default_eid)
		doc_default = frappe.get_doc(
			{
				"doctype": "Branch Sync Inbox",
				"event_id": default_eid,
				"payload_hash": "h-default",
				"branch_id": "BR01",
			}
		)
		doc_default.insert(ignore_permissions=True)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", default_eid, "status"), "RECEIVED")

	def test_stage_specific_dependency_schema_constraints(self) -> None:
		event_id = f"TEST-DEP-{uuid.uuid4().hex[:12]}"
		anchor_key = f"POS Invoice::{event_id}"
		self._dep_event_ids.append(event_id)
		self._anchor_keys.append(anchor_key)
		now = frappe.utils.now_datetime()

		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dep_anchor`
				(`doc_key`, `stage2_done`, `processed`, `blocked_by_upstream`, `updated_at`)
			VALUES (%s, 1, 0, 0, %s)
			""",
			(anchor_key, now),
		)
		anchor = frappe.db.sql(
			"SELECT stage2_done, processed FROM `jk_sync_dep_anchor` WHERE doc_key = %s",
			(anchor_key,),
			as_dict=True,
		)[0]
		self.assertEqual((int(anchor["stage2_done"]), int(anchor["processed"])), (1, 0))

		# Same upstream doc can have distinct stage-specific edges (STAGE2_DONE vs PROCESSED)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency`
				(`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				 `required_stage`, `applies_to_stage`, `is_satisfied`, `created_at`)
			VALUES
				(%s, 'BR01', 'POS Invoice', 'INV-001', 'STAGE2_DONE', 'STAGE2', 0, %s),
				(%s, 'BR01', 'POS Invoice', 'INV-001', 'PROCESSED', 'STAGE3', 0, %s)
			""",
			(event_id, now, event_id, now),
		)
		count = frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_dependency` WHERE event_id = %s",
			(event_id,),
		)[0][0]
		self.assertEqual(int(count), 2)

		# Duplicate identical edge must violate uq_event_dep
		with self.assertRaises(Exception):
			frappe.db.sql(
				"""
				INSERT INTO `jk_sync_dependency`
					(`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
					 `required_stage`, `applies_to_stage`, `is_satisfied`, `created_at`)
				VALUES (%s, 'BR01', 'POS Invoice', 'INV-001', 'STAGE2_DONE', 'STAGE2', 0, %s)
				""",
				(event_id, now),
			)

	def test_fixture_export_hygiene_and_zero_overlap(self) -> None:
		def _resolve_fixture(app_name: str, target_dt: str) -> set[str]:
			for item in frappe.get_hooks("fixtures", app_name=app_name):
				if isinstance(item, dict) and (item.get("dt") or item.get("doctype")) == target_dt:
					return set(
						frappe.get_all(
							target_dt,
							filters=item.get("filters"),
							or_filters=item.get("or_filters"),
							pluck="name",
							limit_page_length=0,
						)
					)
			self.fail(f"App {app_name} must define a filtered fixture dict for {target_dt}")

		jk_cf = _resolve_fixture("jk_sync", "Custom Field")
		jh_cf = _resolve_fixture("jahan_kodak", "Custom Field")
		jk_ps = _resolve_fixture("jk_sync", "Property Setter")
		jh_ps = _resolve_fixture("jahan_kodak", "Property Setter")

		# Required POS Invoice custom field must belong exclusively to jk_sync
		self.assertIn("POS Invoice-custom_pos_opening_entry", jk_cf)
		self.assertNotIn("POS Invoice-custom_pos_opening_entry", jh_cf)

		# Zero duplication between jk_sync and jahan_kodak
		self.assertEqual(jk_cf & jh_cf, set())
		self.assertEqual(jk_ps & jh_ps, set())

		# Legacy migrated fields and unrelated ERPNext/HRMS system fields must be excluded
		for forbidden in (*LEGACY_MIGRATED_CUSTOM_FIELDS, "Employee-grade", "GL Entry-branch"):
			self.assertNotIn(forbidden, jk_cf)
			self.assertNotIn(forbidden, jh_cf)
		for forbidden in (*LEGACY_MIGRATED_PROPERTY_SETTERS, "Sales Invoice-naming_series-options"):
			self.assertNotIn(forbidden, jk_ps)
			self.assertNotIn(forbidden, jh_ps)

		# On-disk fixtures must align with filtered sets
		jk_cf_disk = {
			d["name"]
			for d in json.load(
				open(os.path.join(frappe.get_app_path("jk_sync", "fixtures"), "custom_field.json"))
			)
		}
		self.assertIn("POS Invoice-custom_pos_opening_entry", jk_cf_disk)
		self.assertEqual(jk_cf_disk, jk_cf)

	def test_ensure_sync_v2_schema_does_not_commit_outer_transaction(self) -> None:
		# On an already-initialized database, ensure_sync_v2_schema() must execute zero DDL
		# and zero explicit commits so callers retain full transaction ownership.
		probe_id = f"TEST-TX-OWNER-{uuid.uuid4().hex[:10]}"
		self._recompute_ids.append(probe_id)
		now = frappe.utils.now_datetime()

		frappe.db.commit()  # Start a clean transaction boundary
		frappe.db.sql(
			"INSERT INTO `jk_sync_dep_recompute` (`event_id`, `created_at`) VALUES (%s, %s)",
			(probe_id, now),
		)

		ensure_sync_v2_schema()
		frappe.db.rollback()

		exists_after_rollback = frappe.db.sql(
			"SELECT 1 FROM `jk_sync_dep_recompute` WHERE `event_id` = %s",
			(probe_id,),
		)
		self.assertEqual(
			exists_after_rollback,
			(),
			msg="ensure_sync_v2_schema() committed an unrelated outer transaction",
		)

	def test_existing_sync_modules_import_cleanly(self) -> None:
		modules = (
			"jk_sync.install",
			"jk_sync.db.schema",
			"jk_sync.sync.events",
			"jk_sync.sync.outbox",
			"jk_sync.sync.master_data",
			"jk_sync.sync.stock",
			"jk_sync.api.receiver",
			"jk_sync.api.master",
			"jk_sync.handlers.pos_invoice",
			"jk_sync.handlers.pos_opening",
			"jk_sync.handlers.pos_closing",
			"jk_sync.handlers.pos_exchange",
		)
		for module_path in modules:
			mod = importlib.import_module(module_path)
			self.assertIsNotNone(mod)
