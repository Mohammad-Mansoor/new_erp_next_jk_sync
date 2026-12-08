"""Phase 2.7 tests: Ops UX schema & JS checks, sanitized CSV/XLSX exports,
audited Outbox/Inbox bulk retry across all 11 scenarios, and Phase E monitoring & alerting.
"""

from __future__ import annotations

import csv
import io
import json
import os
import uuid
import zipfile
from datetime import timedelta
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import now_datetime

from jk_sync.sync.monitoring import (
	MARKER_ALERT_COOLDOWN,
	check_sync_health_alerts,
	get_sync_health_summary,
)
from jk_sync.sync.retry_ops import (
	bulk_retry_inbox_events,
	bulk_retry_outbox_events,
	export_sync_logs,
	sanitize_csv_cell,
)


class TestPhase27OpsUxAndBulkRetry(FrappeTestCase):
	def setUp(self) -> None:
		self._tag = uuid.uuid4().hex[:8].upper()
		self.branch_id = f"TOPS_{self._tag}"
		self._created_outbox: list[str] = []
		self._created_inbox: list[str] = []
		self._created_users: list[str] = []
		self._next_ib_seq = 0
		self._error_log_cutoff = now_datetime()

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		try:
			frappe.db.rollback()
		except Exception:
			pass
		if self._created_outbox:
			ph = ", ".join(["%s"] * len(self._created_outbox))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Outbox` WHERE name IN ({ph})", tuple(self._created_outbox))
		if self._created_inbox:
			ph = ", ".join(["%s"] * len(self._created_inbox))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Inbox` WHERE name IN ({ph})", tuple(self._created_inbox))
			frappe.db.sql(f"DELETE FROM `jk_sync_dlq_propagation` WHERE last_event_id IN ({ph})", tuple(self._created_inbox))
			frappe.db.sql(f"DELETE FROM `jk_sync_dependency` WHERE event_id IN ({ph})", tuple(self._created_inbox))
		for u in self._created_users:
			frappe.db.sql("DELETE FROM `tabHas Role` WHERE parent = %s", (u,))
			frappe.db.sql("DELETE FROM `tabUser` WHERE name = %s", (u,))
		frappe.db.sql("DELETE FROM `jk_sync_runtime_lock` WHERE lock_name = %s", (MARKER_ALERT_COOLDOWN,))
		frappe.db.sql(
			"DELETE FROM `tabError Log` WHERE creation >= %s AND (method LIKE %s OR error LIKE %s)",
			(self._error_log_cutoff, "JK Sync Alert%", "%JK Sync Health Alert%"),
		)
		frappe.db.commit()

	def _ins_outbox(self, suffix: str, status: str, *, seq_id: int = 100, summary: str = "") -> str:
		eid = f"EVT-OPS-OB-{self._tag}-{suffix}"
		self._created_outbox.append(eid)
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Outbox`
			(name, event_id, event_type, branch_id, seq_id, status, retry_count, fence_version, last_error_summary, error_log, creation, modified, docstatus, idx)
			VALUES (%s, %s, 'POS Invoice', %s, %s, %s, 1, 3, %s, %s, NOW(), NOW(), 0, 0)
			""",
			(eid, eid, self.branch_id, seq_id, status, summary, summary),
		)
		frappe.db.commit()
		return eid

	def _ins_inbox(self, suffix: str, status: str, *, failed_stage: str | None = None) -> str:
		self._next_ib_seq += 1
		eid = f"EVT-OPS-IB-{self._tag}-{suffix}"
		self._created_inbox.append(eid)
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox`
			(name, event_id, payload_hash, branch_id, branch_seq_id, event_type, status, failed_stage, retry_count, fence_version, creation, modified, docstatus, idx)
			VALUES (%s, %s, %s, %s, %s, 'POS Invoice', %s, %s, 1, 2, NOW(), NOW(), 0, 0)
			""",
			(eid, eid, f"h-{suffix}", self.branch_id, self._next_ib_seq, status, failed_stage),
		)
		frappe.db.commit()
		return eid

	def test_01_doctype_ux_fields_and_js_files(self) -> None:
		"""New UX columns exist cleanly on Outbox/Inbox DocTypes & JS uses audited bulk_retry endpoints."""
		ob_meta = frappe.get_meta("Branch Sync Outbox")
		ib_meta = frappe.get_meta("Branch Sync Inbox")
		for fname in (
			"branch_id",
			"error_category",
			"last_error_summary",
			"last_attempt_at",
			"last_manual_retry_by",
			"last_manual_retry_at",
			"error_history",
		):
			self.assertTrue(ob_meta.has_field(fname), f"Outbox missing {fname}")
		for fname in (
			"error_category",
			"last_error_summary",
			"last_attempt_at",
			"last_manual_retry_by",
			"last_manual_retry_at",
			"error_history",
		):
			self.assertTrue(ib_meta.has_field(fname), f"Inbox missing {fname}")

		dt_root = os.path.join(frappe.get_app_path("jk_sync"), "jahan_kodak_sync", "doctype")
		ob_js = open(os.path.join(dt_root, "branch_sync_outbox", "branch_sync_outbox.js"), encoding="utf-8").read()
		self.assertNotIn("frappe.db.set_value('Branch Sync Outbox'", ob_js)
		self.assertIn("jk_sync.sync.retry_ops.bulk_retry_outbox_events", ob_js)
		self.assertTrue(os.path.exists(os.path.join(dt_root, "branch_sync_outbox", "branch_sync_outbox_list.js")))
		self.assertTrue(os.path.exists(os.path.join(dt_root, "branch_sync_inbox", "branch_sync_inbox.js")))
		self.assertTrue(os.path.exists(os.path.join(dt_root, "branch_sync_inbox", "branch_sync_inbox_list.js")))

	def test_02_export_csv_and_xlsx_formula_injection_and_secret_redaction(self) -> None:
		"""CSV & XLSX exports protect formula cells, exclude secrets, and preserve UTF-8."""
		self.assertEqual(sanitize_csv_cell("=cmd|'/C calc'!A0"), "'=cmd|'/C calc'!A0")
		self.assertEqual(sanitize_csv_cell("+1+1"), "'+1+1")
		self.assertEqual(sanitize_csv_cell("-2+3"), "'-2+3")
		self.assertEqual(sanitize_csv_cell("@SUM(1,2)"), "'@SUM(1,2)")

		eid = self._ins_outbox(
			"EXP",
			"RETRY_SEND",
			summary="=1+1 Authorization: Bearer secret12345 X-Signature: deadbeef999",
		)
		res_csv = export_sync_logs("Branch Sync Outbox", names=[eid], file_format="csv")
		text = res_csv["content"].decode("utf-8-sig")
		self.assertNotIn("secret12345", text)
		self.assertNotIn("deadbeef999", text)
		rows = list(csv.reader(io.StringIO(text)))
		self.assertEqual(len(rows), 2)
		self.assertTrue(rows[1][12].startswith("'="))

		res_xlsx = export_sync_logs("Branch Sync Outbox", names=[eid], file_format="xlsx")
		self.assertEqual(res_xlsx["format"], "xlsx")
		self.assertTrue(res_xlsx["filename"].endswith(".xlsx"))
		zf = zipfile.ZipFile(io.BytesIO(res_xlsx["content"]))
		self.assertIn("xl/workbook.xml", zf.namelist())

	def test_03_bulk_retry_outbox_and_inbox_safety_scenarios(self) -> None:
		"""Verify all bulk retry permissions, DLQ gate, active lease rejection, sequence & dependency preservation."""
		ob_retry = self._ins_outbox("R", "RETRY_SEND", seq_id=701)
		ob_perm = self._ins_outbox("P", "PERMANENT_FAILED", seq_id=702)
		ob_done = self._ins_outbox("D", "PROCESSED", seq_id=703)
		ob_dlq = self._ins_outbox("Q", "DEAD_LETTER_CLOUD", seq_id=704)
		ob_blk = self._ins_outbox("B", "BLOCKED_CLOUD", seq_id=705)
		ob_lease = self._ins_outbox("L", "SENDING", seq_id=706)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Outbox` SET locked_by='live-w', claim_token='tok', lease_expires_at=%s WHERE name=%s",
			(now_datetime() + timedelta(minutes=5), ob_lease),
		)
		frappe.db.commit()

		# Permission check: non-System Manager denied DLQ reopen
		low_user = f"low_{self._tag.lower()}@example.com"
		self._created_users.append(low_user)
		frappe.get_doc(
			{
				"doctype": "User",
				"email": low_user,
				"first_name": "Low",
				"enabled": 1,
				"send_welcome_email": 0,
				"roles": [{"role": "Sales User"}],
			}
		).insert(ignore_permissions=True)
		frappe.db.commit()
		frappe.set_user(low_user)
		with self.assertRaises(frappe.PermissionError):
			bulk_retry_outbox_events([ob_dlq], reason="no-role", allow_dead_letter=1)

		frappe.set_user("Administrator")
		res_ob = bulk_retry_outbox_events(
			[ob_retry, ob_perm, ob_perm, ob_done, ob_dlq, ob_blk, ob_lease],
			reason="Batch check Authorization: Bearer topsecret",
			allow_dead_letter=0,
			allow_blocked=0,
		)
		by_name = {r["name"]: r for r in res_ob["results"] if r["reason"] != "DUPLICATE_SELECTION"}
		self.assertEqual(res_ob["summary"]["queued"], 2)
		self.assertEqual(by_name[ob_retry]["new_status"], "RETRY_SEND")
		self.assertEqual(by_name[ob_perm]["new_status"], "RETRY_SEND")
		self.assertEqual(by_name[ob_done]["reason"], "ALREADY_DELIVERED_OR_PROCESSED")
		self.assertEqual(by_name[ob_dlq]["reason"], "DEAD_LETTER_REQUIRES_EXPLICIT_REOPEN")
		self.assertEqual(by_name[ob_blk]["reason"], "BLOCKED_CLOUD_REQUIRES_UPSTREAM_RESOLUTION")
		self.assertEqual(by_name[ob_lease]["reason"], "ACTIVE_LEASE")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Outbox", ob_perm, "seq_id")), 702)
		hist = json.loads(frappe.db.get_value("Branch Sync Outbox", ob_perm, "error_history"))
		self.assertEqual(hist[-1]["action"], "MANUAL_RETRY")
		self.assertNotIn("topsecret", hist[-1]["summary"])

		# Explicit DLQ reopen with System Manager role
		res_dlq_ok = bulk_retry_outbox_events([ob_dlq], reason="Verified tax fix", allow_dead_letter=1)
		self.assertEqual(res_dlq_ok["summary"]["queued"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", ob_dlq, "status"), "RETRY_SEND")

		# Inbox scenarios: FAILED STAGE3 -> STAGE2_DONE; DEAD_LETTER gated then reopened with L10; PROCESSED rejected
		ib_s2 = self._ins_inbox("IB-S2", "FAILED", failed_stage="STAGE2")
		ib_s3 = self._ins_inbox("IB-S3", "FAILED", failed_stage="STAGE3")
		ib_dlq = self._ins_inbox("IB-DLQ", "DEAD_LETTER", failed_stage="STAGE2")
		ib_dep = self._ins_inbox("IB-DEP", "BLOCKED_BY_DEPENDENCY")
		ib_done = self._ins_inbox("IB-DONE", "PROCESSED")

		res_ib = bulk_retry_inbox_events([ib_s2, ib_s3, ib_dlq, ib_dep, ib_done], reason="Fix master")
		ib_map = {r["name"]: r for r in res_ib["results"]}
		self.assertEqual(ib_map[ib_s2]["new_status"], "RECEIVED")
		self.assertEqual(ib_map[ib_s3]["new_status"], "STAGE2_DONE")
		self.assertEqual(ib_map[ib_dlq]["reason"], "DEAD_LETTER_REQUIRES_EXPLICIT_REOPEN")
		self.assertEqual(ib_map[ib_dep]["reason"], "DEPENDENCY_BLOCKED_UNBLOCK_UPSTREAM_FIRST")
		self.assertEqual(ib_map[ib_done]["reason"], "ALREADY_PROCESSED_NO_REPLAY")

		res_ib_dlq = bulk_retry_inbox_events([ib_dlq], reason="Admin DLQ reopen", allow_dead_letter=1)
		self.assertEqual(res_ib_dlq["summary"]["queued"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ib_dlq, "status"), "RECEIVED")

	def test_04_monitoring_health_summary_and_cooldown_alerting(self) -> None:
		"""get_sync_health_summary computes exact metrics & check_sync_health_alerts enforces cooldown."""
		self._ins_inbox("MON-DLQ", "DEAD_LETTER", failed_stage="STAGE2")
		summary = get_sync_health_summary()
		self.assertGreaterEqual(summary["inbox"]["dead_letter"], 1)
		self.assertIn("DEAD_LETTER_EVENT", summary["active_issues"])
		self.assertEqual(summary["overall_status"], "WARNING")

		with patch("frappe.utils.background_jobs.get_queue", side_effect=ConnectionError("Redis offline")):
			s_down = get_sync_health_summary()
		self.assertFalse(s_down["rq"]["available"])
		self.assertIn("QUEUE_OUTAGE", s_down["active_issues"])
		self.assertEqual(s_down["overall_status"], "CRITICAL")

		a1 = check_sync_health_alerts(alert_cooldown_seconds=900)
		self.assertTrue(a1["alerted"])
		a2 = check_sync_health_alerts(alert_cooldown_seconds=900)
		self.assertFalse(a2["alerted"])
		self.assertTrue(a2["suppressed_by_cooldown"])
