"""Phase 2.6 tests: Cloud-to-Branch status feedback feed, cursor pagination, HMAC security,
branch isolation, crash-safe cursor progression, and terminal status monotonicity.
"""

from __future__ import annotations

import hmac
import hashlib
import json
import uuid
from unittest.mock import patch

import frappe
import requests
from frappe.tests.utils import FrappeTestCase
from frappe.utils import now_datetime

from jk_sync.api.receiver import get_branch_status_updates
from jk_sync.sync.status_feed import (
	append_status_changes_in_tx,
	apply_status_change_page_in_tx,
	poll_branch_status_feedback,
	pull_branch_status_changes,
)


class _FakeReq:
	def __init__(self, headers: dict[str, str], raw_body: bytes = b"") -> None:
		self.headers = headers
		self._raw_body = raw_body

	def get_data(self) -> bytes:
		return self._raw_body


class _FakeResp:
	def __init__(self, status_code: int, payload: dict) -> None:
		self.status_code = status_code
		self._payload = payload
		self.text = json.dumps(payload)

	def json(self) -> dict:
		return self._payload


class TestPhase26StatusFeedback(FrappeTestCase):
	def setUp(self) -> None:
		self._tag = uuid.uuid4().hex[:8].upper()
		self.branch_a = f"TSFA_{self._tag}"
		self.branch_b = f"TSFB_{self._tag}"
		self.secret_a = f"sec-a-{self._tag}"
		self.secret_b = f"sec-b-{self._tag}"
		self._created_event_ids: list[str] = []

		for bid, sec in ((self.branch_a, self.secret_a), (self.branch_b, self.secret_b)):
			frappe.get_doc(
				{
					"doctype": "Cloud Branch Master",
					"branch_id": bid,
					"branch_name": bid,
					"api_key": f"key_{bid}",
					"api_secret": sec,
					"is_active": 1,
				}
			).insert(ignore_permissions=True)

		self._orig_cursor = frappe.db.get_single_value("Branch Sync Config", "last_status_cursor")
		frappe.db.commit()

	def tearDown(self) -> None:
		try:
			frappe.db.rollback()
		except Exception:
			pass
		if self._created_event_ids:
			ph = ", ".join(["%s"] * len(self._created_event_ids))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Outbox` WHERE name IN ({ph})", tuple(self._created_event_ids))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Inbox` WHERE event_id IN ({ph})", tuple(self._created_event_ids))
		frappe.db.sql(
			"DELETE FROM `jk_sync_status_change` WHERE branch_id IN (%s, %s)",
			(self.branch_a, self.branch_b),
		)
		frappe.db.sql(
			"DELETE FROM `jk_sync_branch_cursor` WHERE branch_id IN (%s, %s)",
			(self.branch_a, self.branch_b),
		)
		frappe.db.sql(
			"DELETE FROM `tabCloud Branch Master` WHERE branch_id IN (%s, %s)",
			(self.branch_a, self.branch_b),
		)
		frappe.db.sql(
			"DELETE FROM `__Auth` WHERE doctype = 'Cloud Branch Master' AND name IN (%s, %s)",
			(self.branch_a, self.branch_b),
		)
		frappe.db.sql(
			"DELETE FROM `jk_sync_runtime_lock` WHERE lock_name IN ('status_feedback_poller', 'telemetry:status_poll_last')"
		)
		frappe.db.set_single_value(
			"Branch Sync Config",
			"last_status_cursor",
			str(self._orig_cursor or "0"),
			update_modified=False,
		)
		frappe.db.commit()

		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0)
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0)

	def _insert_outbox(self, suffix: str, *, status: str = "SENT_AWAITING_PROCESSING") -> str:
		eid = f"EVT-SF-{self._tag}-{suffix}"
		self._created_event_ids.append(eid)
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Outbox`
			(name, event_id, event_type, branch_id, seq_id, status, retry_count, fence_version, creation, modified, docstatus, idx)
			VALUES (%s, %s, 'POS Invoice', %s, NULL, %s, 0, 0, NOW(), NOW(), 0, 0)
			""",
			(eid, eid, self.branch_a, status),
		)
		frappe.db.commit()
		return eid

	def _signed_headers(self, branch_id: str, secret: str, raw_body: bytes) -> dict[str, str]:
		from jk_sync.sync.outbox import compute_outbox_signature

		ts = str(int(now_datetime().timestamp()))
		sig = compute_outbox_signature(branch_id, ts, raw_body, secret)
		return {
			"X-Branch-ID": branch_id,
			"X-Timestamp": ts,
			"X-Signature": sig,
			"Content-Type": "application/json",
		}

	def test_01_paginated_pull_and_branch_isolation(self) -> None:
		"""Status changes append monotonically per branch and paginate cleanly without cross-branch leak."""
		eids_a = [self._insert_outbox(f"A{i}") for i in range(5)]
		eid_b = f"EVT-SFB-{self._tag}-0"
		self._created_event_ids.append(eid_b)

		now = now_datetime()
		changes = [
			{"branch_id": self.branch_a, "event_id": eid, "status": "RECEIVED", "changed_at": now}
			for eid in eids_a
		] + [{"branch_id": self.branch_b, "event_id": eid_b, "status": "PROCESSED", "changed_at": now}]

		with patch("jk_sync.sync.status_feed.is_status_feed_enabled", return_value=True):
			cnt = append_status_changes_in_tx(changes)
			frappe.db.commit()
		self.assertEqual(cnt, 6)

		p1 = pull_branch_status_changes(self.branch_a, after_cursor=0, limit=2)
		self.assertEqual(len(p1["changes"]), 2)
		self.assertTrue(p1["has_more"])
		self.assertEqual(p1["next_cursor"], 2)

		p2 = pull_branch_status_changes(self.branch_a, after_cursor=p1["next_cursor"], limit=2)
		self.assertEqual(len(p2["changes"]), 2)
		self.assertTrue(p2["has_more"])
		self.assertEqual(p2["next_cursor"], 4)

		p3 = pull_branch_status_changes(self.branch_a, after_cursor=p2["next_cursor"], limit=2)
		self.assertEqual(len(p3["changes"]), 1)
		self.assertFalse(p3["has_more"])
		self.assertEqual(p3["next_cursor"], 5)

		pb = pull_branch_status_changes(self.branch_b, after_cursor=0, limit=10)
		self.assertEqual([c["event_id"] for c in pb["changes"]], [eid_b])

	def test_02_http_endpoint_auth_and_branch_isolation(self) -> None:
		"""get_branch_status_updates enforces Cloud role, valid HMAC signature, and exact branch matching."""
		with patch.object(frappe.local, "request", _FakeReq({}, b'{"after_cursor":0}'), create=True):
			res_nc = get_branch_status_updates()
		self.assertEqual(frappe.local.response["http_status_code"], 403)
		self.assertEqual(res_nc["error_code"], "NOT_CLOUD_SERVER")

		body_a = json.dumps({"branch_id": self.branch_a, "after_cursor": 0, "limit": 10}).encode("utf-8")
		bad_hdr = self._signed_headers(self.branch_a, "wrong-secret", body_a)
		with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
			with patch.object(frappe.local, "request", _FakeReq(bad_hdr, body_a), create=True):
				res_bad = get_branch_status_updates()
		self.assertEqual(frappe.local.response["http_status_code"], 401)
		self.assertEqual(res_bad["error_code"], "INVALID_SIGNATURE")

		body_mis = json.dumps({"branch_id": self.branch_b, "after_cursor": 0}).encode("utf-8")
		mismatch_hdr = self._signed_headers(self.branch_a, self.secret_a, body_mis)
		with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
			with patch.object(frappe.local, "request", _FakeReq(mismatch_hdr, body_mis), create=True):
				res_mis = get_branch_status_updates()
		self.assertEqual(frappe.local.response["http_status_code"], 403)
		self.assertEqual(res_mis["error_code"], "BRANCH_ID_MISMATCH")

	def test_03_monotonic_terminal_protection_dlq_reopen_and_cursor_safety(self) -> None:
		"""Out-of-order RECEIVED cannot downgrade PROCESSED; DEAD_LETTER->RETRY_WAIT reopens cleanly; repeated replay idempotent."""
		frappe.db.set_single_value("Branch Sync Config", "last_status_cursor", "0", update_modified=False)
		frappe.db.commit()
		eid_done = self._insert_outbox("DONE", status="PROCESSED")
		eid_dlq = self._insert_outbox("DLQ", status="DEAD_LETTER_CLOUD")
		eid_prog = self._insert_outbox("PROG", status="SENT_AWAITING_PROCESSING")

		now = now_datetime()
		st_res = apply_status_change_page_in_tx(
			[
				{
					"branch_id": self.branch_a,
					"cursor_seq": 1,
					"event_id": eid_done,
					"status": "RECEIVED",
					"changed_at": now,
				},
				{
					"branch_id": self.branch_a,
					"cursor_seq": 2,
					"event_id": eid_dlq,
					"status": "RETRY_WAIT",
					"changed_at": now,
				},
				{
					"branch_id": self.branch_a,
					"cursor_seq": 3,
					"event_id": eid_prog,
					"status": "PROCESSED",
					"remote_doctype": "POS Invoice",
					"remote_docname": f"CLD-{self._tag}",
					"consolidated_sales_invoice": f"CSI-{self._tag}",
					"changed_at": now,
				},
			],
			branch_id=self.branch_a,
			next_cursor=3,
		)
		self.assertEqual(st_res["skipped_stale"], 1)
		self.assertEqual(st_res["applied"], 2)
		self.assertEqual(st_res["cursor_updated"], 3)

		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", eid_done, "status"), "PROCESSED")
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", eid_dlq, "status"), "SENT_AWAITING_PROCESSING")
		prog_row = frappe.db.get_value(
			"Branch Sync Outbox",
			eid_prog,
			["status", "cloud_docname", "consolidated_sales_invoice", "completed_at"],
			as_dict=True,
		)
		self.assertEqual(prog_row.status, "PROCESSED")
		self.assertEqual(prog_row.cloud_docname, f"CLD-{self._tag}")
		self.assertEqual(prog_row.consolidated_sales_invoice, f"CSI-{self._tag}")
		self.assertIsNotNone(prog_row.completed_at)

		st_rep = apply_status_change_page_in_tx(
			[
				{
					"branch_id": self.branch_a,
					"cursor_seq": 3,
					"event_id": eid_prog,
					"status": "PROCESSED",
					"changed_at": now,
				}
			],
			branch_id=self.branch_a,
			next_cursor=3,
		)
		self.assertEqual(st_rep["applied"], 1)

	def test_04_poller_end_to_end_pages_and_db_failure_preserves_cursor(self) -> None:
		"""poll_branch_status_feedback paginates HTTP pages and keeps cursor unchanged if apply fails."""
		e1 = self._insert_outbox("POLL1")
		e2 = self._insert_outbox("POLL2")
		now = now_datetime()

		with patch("jk_sync.sync.status_feed.is_status_feed_enabled", return_value=True):
			append_status_changes_in_tx(
				[
					{"branch_id": self.branch_a, "event_id": e1, "status": "STAGE2_DONE", "changed_at": now},
					{"branch_id": self.branch_a, "event_id": e2, "status": "DEAD_LETTER", "error_summary": "Bad tax rule", "changed_at": now},
				]
			)
			frappe.db.commit()

		cfg = {
			"branch_id": self.branch_a,
			"cloud_url": "https://cloud.invalid.local",
			"api_secret": self.secret_a,
			"is_cloud": 0,
			"sync_v2_enabled": 1,
		}

		def _http_pull(session_self, url, data=None, headers=None, timeout=None):
			body = json.loads(data.decode("utf-8")) if isinstance(data, (bytes, bytearray)) else {}
			after = int(body.get("after_cursor", 0))
			lim = int(body.get("limit", 1))
			page = pull_branch_status_changes(self.branch_a, after_cursor=after, limit=lim)
			return _FakeResp(200, {"message": page})

		frappe.db.sql(
			"UPDATE `tabSingles` SET value='0' WHERE doctype='Branch Sync Config' AND field='last_status_cursor'"
		)
		frappe.db.commit()

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=cfg):
			with patch("jk_sync.sync.status_feed.apply_status_change_page_in_tx", side_effect=RuntimeError("db-fail")):
				with patch.object(requests.Session, "post", new=_http_pull):
					with self.assertRaises(RuntimeError):
						poll_branch_status_feedback(page_limit=1)
		self.assertEqual(frappe.db.get_single_value("Branch Sync Config", "last_status_cursor"), "0")

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=cfg):
			with patch.object(requests.Session, "post", new=_http_pull):
				m_ok = poll_branch_status_feedback(page_limit=1)

		self.assertGreaterEqual(m_ok["pages"], 2)
		self.assertEqual(m_ok["applied"], 2)
		self.assertEqual(m_ok["end_cursor"], 2)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e1, "status"), "SENT_AWAITING_PROCESSING")
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e2, "status"), "DEAD_LETTER_CLOUD")
