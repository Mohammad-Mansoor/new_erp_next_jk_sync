"""Phase 2.1 tests: Stage 1 `receive_sync_batch()` reception, idempotency, concurrency, rollback, and isolation.

All tests target `development.localhost` exclusively without modifying its persistent
`Branch Sync Config` (`is_cloud=0`, `sync_v2_enabled=0`). Disposable test records are
cleaned up in `tearDown()` so all baseline database counts remain exact.
"""

from __future__ import annotations

import gzip
import json
import threading
import time
import uuid
from types import SimpleNamespace
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

from jk_sync.api.receiver import receive_sync_batch, receive_sync_event
from jk_sync.sync.stage1 import (
	MAX_BATCH_SIZE,
	compute_batch_signature,
	compute_canonical_payload_hash,
	compute_canonical_payload_json,
	ingest_sync_batch,
)


class _FakeRequest:
	def __init__(self, headers: dict[str, str], raw_body: bytes) -> None:
		self.headers = headers
		self._raw_body = raw_body

	def get_data(self) -> bytes:
		return self._raw_body


class TestPhase21Stage1ReceiveBatch(FrappeTestCase):
	"""Comprehensive verification of Phase 2.1 Stage 1 (`receive_sync_batch`)."""

	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.db.rollback()

		self._run_tag = uuid.uuid4().hex[:8].upper()
		self.branch_1 = f"TBR1_{self._run_tag}"
		self.branch_2 = f"TBR2_{self._run_tag}"
		self.secret_1 = f"sec1_{self._run_tag}"
		self.secret_2 = f"sec2_{self._run_tag}"
		self.cashier_1 = f"p21_c1_{self._run_tag.lower()}@example.com"
		self.cashier_2 = f"p21_c2_{self._run_tag.lower()}@example.com"

		self._created_event_ids: list[str] = []
		self._created_anchor_keys: list[str] = []
		self._created_branches: list[str] = [self.branch_1, self.branch_2]
		self._created_users: list[str] = [self.cashier_1, self.cashier_2]
		self._error_log_cutoff = frappe.utils.now_datetime()

		for br, sec in ((self.branch_1, self.secret_1), (self.branch_2, self.secret_2)):
			frappe.get_doc(
				{
					"doctype": "Cloud Branch Master",
					"branch_id": br,
					"api_key": f"key_{br}",
					"api_secret": sec,
				}
			).insert(ignore_permissions=True)

		for email, br in ((self.cashier_1, self.branch_1), (self.cashier_2, self.branch_2)):
			user = frappe.get_doc(
				{
					"doctype": "User",
					"email": email,
					"first_name": "P21",
					"last_name": br,
					"enabled": 1,
					"send_welcome_email": 0,
					"branch_id": br,
					"roles": [{"role": "Sales User"}],
				}
			)
			user.insert(ignore_permissions=True)

		frappe.db.commit()

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		else:
			frappe.db.rollback()

		# Clean up all disposable Inbox, dependency, anchor, fairness, cursor, lane, auth, and error rows
		if self._created_branches:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dependency` WHERE `branch_id` IN %s",
				(tuple(self._created_branches),),
			)
			frappe.db.sql(
				"DELETE FROM `tabBranch Sync Inbox` WHERE `branch_id` IN %s",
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
			non_stock_keys = tuple(f"S3::NON_STOCK::{b}" for b in self._created_branches)
			frappe.db.sql(
				"DELETE FROM `jk_sync_stage3_group` WHERE `group_key` IN %s",
				(non_stock_keys,),
			)

		if self._created_event_ids:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dependency` WHERE `event_id` IN %s",
				(tuple(self._created_event_ids),),
			)
			frappe.db.sql(
				"DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s OR `event_id` IN %s",
				(tuple(self._created_event_ids), tuple(self._created_event_ids)),
			)

		if self._created_anchor_keys:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` IN %s",
				(tuple(self._created_anchor_keys),),
			)

		for email in self._created_users:
			if frappe.db.exists("User", email):
				frappe.delete_doc("User", email, force=True, ignore_permissions=True)

		for br in self._created_branches:
			if frappe.db.exists("Cloud Branch Master", br):
				frappe.delete_doc("Cloud Branch Master", br, force=True, ignore_permissions=True)

		frappe.db.sql(
			"""
			DELETE FROM `tabError Log`
			WHERE `method` = 'Sync v2 Stage 1 Batch Ingest Error'
				AND `creation` >= %s
			""",
			(self._error_log_cutoff,),
		)

		frappe.db.commit()
		# Assert persistent Branch Sync Config was never altered
		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0)
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0)

	def _new_event_id(self, prefix: str = "EVT") -> str:
		eid = f"{prefix}-{self._run_tag}-{uuid.uuid4().hex[:10]}"
		self._created_event_ids.append(eid)
		return eid

	def _make_event(
		self,
		*,
		event_id: str | None = None,
		branch_id: str | None = None,
		branch_seq_id: int = 1001,
		event_type: str = "POS Invoice",
		owner: str | None = None,
		doc_name: str | None = None,
		doc_extra: dict | None = None,
		extra: dict | None = None,
	) -> dict:
		eid = event_id or self._new_event_id()
		br = branch_id or self.branch_1
		own = owner if owner is not None else (self.cashier_1 if br == self.branch_1 else self.cashier_2)
		dt_map = {
			"POS Opening": "POS Opening Entry",
			"POS Invoice": "POS Invoice",
			"POS Exchange": "POS Exchange",
			"POS Closing": "POS Closing Entry",
			"Customer": "Customer",
			"Item": "Item",
		}
		dt = dt_map.get(event_type, "POS Invoice")
		dname = doc_name or f"{br}-{dt.replace(' ', '')}-{branch_seq_id}"
		doc_body = {
			"doctype": dt,
			"name": dname,
			"company": "Jahan Kodak",
			"posting_date": "2026-10-21",
			"posting_time": "14:25:36",
		}
		if doc_extra:
			doc_body.update(doc_extra)

		ev: dict = {
			"event_id": eid,
			"branch_id": br,
			"branch_seq_id": branch_seq_id,
			"event_type": event_type,
			"owner": own,
			"source_doctype": dt,
			"source_docname": dname,
			"payload": {"doc": doc_body},
		}
		if extra:
			ev.update(extra)
		return ev

	def _call_batch_endpoint(
		self,
		branch_id: str,
		secret: str,
		body_obj: dict | bytes,
		*,
		gzip_body: bool = False,
		headers_override: dict[str, str] | None = None,
		as_cloud: bool = True,
	) -> tuple[int, dict]:
		if isinstance(body_obj, bytes):
			raw = body_obj
		else:
			raw = json.dumps(body_obj).encode("utf-8")

		headers: dict[str, str] = {}
		if gzip_body:
			raw = gzip.compress(raw)
			headers["Content-Encoding"] = "gzip"

		ts = str(int(time.time()))
		sig = compute_batch_signature(branch_id, ts, raw, secret)
		headers.update(
			{
				"X-Branch-ID": branch_id,
				"X-Timestamp": ts,
				"X-Signature": sig,
			}
		)
		if headers_override is not None:
			headers = headers_override

		prev_request = getattr(frappe.local, "request", None)
		prev_response = getattr(frappe.local, "response", None)
		frappe.local.request = _FakeRequest(headers, raw)
		frappe.local.response = {}
		try:
			if as_cloud:
				with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
					result = receive_sync_batch()
			else:
				result = receive_sync_batch()
			http_status = int(frappe.local.response.get("http_status_code", 200))
			return http_status, result
		finally:
			if prev_request is None:
				if hasattr(frappe.local, "request"):
					delattr(frappe.local, "request")
			else:
				frappe.local.request = prev_request
			if prev_response is not None:
				frappe.local.response = prev_response

	# ------------------------------------------------------------------
	# Test 1: Successful single-event batch (plain JSON + gzip)
	# ------------------------------------------------------------------
	def test_01_single_event_batch_persists_durably_with_metadata_and_gzip(self) -> None:
		ev1 = self._make_event(
			branch_id=self.branch_1,
			branch_seq_id=1001,
			event_type="POS Invoice",
			doc_extra={"customer": "KHALID", "grand_total": 450.0},
		)
		code, resp = self._call_batch_endpoint(
			self.branch_1,
			self.secret_1,
			{"branch_id": self.branch_1, "events": [ev1]},
		)
		self.assertEqual(code, 200)
		self.assertEqual(resp["status"], "OK")
		self.assertEqual(resp["branch_id"], self.branch_1)
		self.assertEqual(resp["summary"], {"total": 1, "accepted": 1, "duplicate": 0, "rejected": 0})
		self.assertEqual(resp["results"][0]["status"], "ACCEPTED")
		self.assertEqual(resp["results"][0]["inbox_status"], "RECEIVED")

		# Verify durable persistence via fresh read after rollback (confirms commit happened before return)
		frappe.db.rollback()
		row = frappe.db.sql(
			"""
			SELECT event_id, branch_id, branch_seq_id, event_type, status, owner_user,
			       source_doctype, source_docname, stage2_priority, posting_datetime,
			       merge_log_posting_date, merge_log_posting_time, payload_hash, payload,
			       migrated_v2, warehouses_verified
			FROM `tabBranch Sync Inbox`
			WHERE event_id = %s
			""",
			(ev1["event_id"],),
			as_dict=True,
		)[0]
		expected_canonical = compute_canonical_payload_json(ev1["payload"])
		self.assertEqual(row["event_id"], ev1["event_id"])
		self.assertEqual(row["branch_id"], self.branch_1)
		self.assertEqual(int(row["branch_seq_id"]), 1001)
		self.assertEqual(row["event_type"], "POS Invoice")
		self.assertEqual(row["status"], "RECEIVED")
		self.assertEqual(row["owner_user"], self.cashier_1)
		self.assertEqual(row["source_doctype"], "POS Invoice")
		self.assertEqual(row["source_docname"], ev1["source_docname"])
		self.assertEqual(int(row["stage2_priority"]), 20)
		self.assertEqual(str(row["posting_datetime"]), "2026-10-21 14:25:36")
		self.assertEqual(str(row["merge_log_posting_date"]), "2026-10-21")
		self.assertEqual(str(row["merge_log_posting_time"]), "14:25:36")
		self.assertEqual(row["payload_hash"], compute_canonical_payload_hash(expected_canonical))
		self.assertEqual(row["payload"], expected_canonical)
		self.assertEqual(int(row["migrated_v2"]), 1)
		self.assertEqual(int(row["warehouses_verified"]), 0)

		# Also verify Content-Encoding: gzip transport works with HMAC over compressed bytes
		ev2 = self._make_event(branch_id=self.branch_1, branch_seq_id=1002, event_type="POS Opening")
		code_gz, resp_gz = self._call_batch_endpoint(
			self.branch_1,
			self.secret_1,
			{"branch_id": self.branch_1, "events": [ev2]},
			gzip_body=True,
		)
		self.assertEqual(code_gz, 200)
		self.assertEqual(resp_gz["status"], "OK")
		self.assertEqual(resp_gz["results"][0]["status"], "ACCEPTED")
		self.assertTrue(frappe.db.exists("Branch Sync Inbox", ev2["event_id"]))

	# ------------------------------------------------------------------
	# Test 2: Multi-event batch, out-of-order sequences & dependency graph
	# ------------------------------------------------------------------
	def test_02_multi_event_batch_out_of_order_sequences_and_dependencies(self) -> None:
		opening_name = f"{self.branch_1}-POE-001"
		sale_name = f"{self.branch_1}-POS-001"
		ret_name = f"{self.branch_1}-RET-001"
		closing_name = f"{self.branch_1}-CLO-001"

		# Pre-seed one satisfied anchor and one dead-lettered anchor to test L7 lookup
		satisfied_opening_key = f"POS Opening Entry::{self.branch_1}-POE-PRE-OK"
		dlq_orig_key = f"POS Invoice::{self.branch_1}-POS-PRE-DLQ"
		self._created_anchor_keys.extend([satisfied_opening_key, dlq_orig_key])
		now = frappe.utils.now_datetime()
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dep_anchor`
				(doc_key, stage2_done, processed, own_dead_letter_event_id, blocked_by_upstream, updated_at)
			VALUES
				(%s, 1, 1, NULL, 0, %s),
				(%s, 0, 0, 'DLQ-ROOT-EVT', 1, %s)
			""",
			(satisfied_opening_key, now, dlq_orig_key, now),
		)
		frappe.db.commit()

		# Deliberately non-contiguous & out-of-order branch_seq_ids: 5010, 5002, 5007, 5001, 5015
		ev_closing = self._make_event(
			branch_seq_id=5010,
			event_type="POS Closing",
			doc_name=closing_name,
			doc_extra={
				"pos_opening_entry": opening_name,
				"pos_transactions": [{"pos_invoice": sale_name}, {"pos_invoice": ret_name}],
			},
		)
		ev_sale = self._make_event(
			branch_seq_id=5002,
			event_type="POS Invoice",
			doc_name=sale_name,
			doc_extra={"custom_pos_opening_entry": opening_name},
		)
		ev_ret = self._make_event(
			branch_seq_id=5007,
			event_type="POS Invoice",
			doc_name=ret_name,
			doc_extra={"custom_pos_opening_entry": f"{self.branch_1}-POE-PRE-OK", "is_return": 1, "return_against": sale_name},
		)
		ev_opening = self._make_event(
			branch_seq_id=5001,
			event_type="POS Opening",
			doc_name=opening_name,
		)
		ev_blocked = self._make_event(
			branch_seq_id=5015,
			event_type="POS Invoice",
			doc_name=f"{self.branch_1}-RET-BLOCKED",
			doc_extra={"is_return": 1, "return_against": f"{self.branch_1}-POS-PRE-DLQ"},
		)

		events = [ev_closing, ev_sale, ev_ret, ev_opening, ev_blocked]
		code, resp = self._call_batch_endpoint(
			self.branch_1,
			self.secret_1,
			{"branch_id": self.branch_1, "events": events},
		)
		self.assertEqual(code, 200)
		self.assertEqual(resp["status"], "OK")
		self.assertEqual(resp["summary"], {"total": 5, "accepted": 5, "duplicate": 0, "rejected": 0})
		# Results preserve exact caller input order
		self.assertEqual([r["event_id"] for r in resp["results"]], [e["event_id"] for e in events])
		self.assertEqual(resp["results"][4]["inbox_status"], "BLOCKED_BY_DEPENDENCY")

		# Verify unmet dependency counts & stage2 priorities in DB
		rows = {
			r["event_id"]: r
			for r in frappe.db.sql(
				"""
				SELECT event_id, stage2_priority, unmet_stage2_deps, unmet_stage3_deps, status
				FROM `tabBranch Sync Inbox`
				WHERE branch_id = %s
				""",
				(self.branch_1,),
				as_dict=True,
			)
		}
		self.assertEqual(int(rows[ev_opening["event_id"]]["stage2_priority"]), 10)
		self.assertEqual(int(rows[ev_opening["event_id"]]["unmet_stage2_deps"]), 0)

		self.assertEqual(int(rows[ev_sale["event_id"]]["stage2_priority"]), 20)
		self.assertEqual(int(rows[ev_sale["event_id"]]["unmet_stage2_deps"]), 1)

		# ev_ret has 2 STAGE2 deps (pre-satisfied opening -> 0 unmet, sale -> 1 unmet) + 1 STAGE3 dep (sale PROCESSED)
		self.assertEqual(int(rows[ev_ret["event_id"]]["unmet_stage2_deps"]), 1)
		self.assertEqual(int(rows[ev_ret["event_id"]]["unmet_stage3_deps"]), 1)

		# ev_closing depends on opening (STAGE2) + 2 POS Invoices (PROCESSED) = 3 unmet STAGE2 deps
		self.assertEqual(int(rows[ev_closing["event_id"]]["stage2_priority"]), 40)
		self.assertEqual(int(rows[ev_closing["event_id"]]["unmet_stage2_deps"]), 3)

		# ev_blocked references a dead-lettered upstream anchor -> immediately BLOCKED_BY_DEPENDENCY
		self.assertEqual(rows[ev_blocked["event_id"]]["status"], "BLOCKED_BY_DEPENDENCY")

		# Proves larger branch_seq_id (5015) did NOT prevent a smaller missing sequence (5003) arriving later!
		ev_late_gap = self._make_event(branch_seq_id=5003, event_type="POS Invoice")
		code2, resp2 = self._call_batch_endpoint(
			self.branch_1,
			self.secret_1,
			{"branch_id": self.branch_1, "events": [ev_late_gap]},
		)
		self.assertEqual(code2, 200)
		self.assertEqual(resp2["results"][0]["status"], "ACCEPTED")
		self.assertTrue(frappe.db.exists("Branch Sync Inbox", ev_late_gap["event_id"]))

	# ------------------------------------------------------------------
	# Test 3: Duplicate events within the same batch
	# ------------------------------------------------------------------
	def test_03_duplicate_events_within_same_batch(self) -> None:
		ev1 = self._make_event(branch_seq_id=2001, doc_extra={"a": 1, "b": 2})
		# Re-ordered dict keys in payload — must produce identical canonical hash -> DUPLICATE_ACK
		ev1_dup = {
			**ev1,
			"payload": {"doc": {**ev1["payload"]["doc"], "b": 2, "a": 1}},
		}

		ev2 = self._make_event(branch_seq_id=2002, doc_extra={"grand_total": 100.0})
		ev2_conflict = {
			**ev2,
			"payload": {"doc": {**ev2["payload"]["doc"], "grand_total": 999.0}},
		}

		code, resp = self._call_batch_endpoint(
			self.branch_1,
			self.secret_1,
			{"branch_id": self.branch_1, "events": [ev1, ev1_dup, ev2, ev2_conflict]},
		)
		self.assertEqual(code, 200)
		self.assertEqual(resp["status"], "PARTIAL")
		self.assertEqual(resp["summary"], {"total": 4, "accepted": 2, "duplicate": 1, "rejected": 1})
		self.assertEqual(resp["results"][0]["status"], "ACCEPTED")
		self.assertEqual(resp["results"][1]["status"], "DUPLICATE_ACK")
		self.assertEqual(resp["results"][2]["status"], "ACCEPTED")
		self.assertEqual(resp["results"][3]["status"], "REJECTED")
		self.assertEqual(resp["results"][3]["error_code"], "EVENT_ID_CONFLICT")

		# Exactly 2 rows persisted; ev2 keeps original payload (grand_total=100.0)
		cnt = frappe.db.count("Branch Sync Inbox", {"branch_id": self.branch_1})
		self.assertEqual(cnt, 2)
		stored_payload = json.loads(frappe.db.get_value("Branch Sync Inbox", ev2["event_id"], "payload"))
		self.assertEqual(stored_payload["doc"]["grand_total"], 100.0)

	# ------------------------------------------------------------------
	# Test 4: Duplicate delivery across separate requests
	# ------------------------------------------------------------------
	def test_04_duplicate_delivery_across_separate_requests(self) -> None:
		ev = self._make_event(branch_seq_id=3001, doc_extra={"grand_total": 250.0})

		code1, resp1 = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [ev]}
		)
		self.assertEqual(code1, 200)
		self.assertEqual(resp1["results"][0]["status"], "ACCEPTED")

		# Simulate downstream Stage 2 progress on the existing Inbox row
		frappe.db.sql(
			"UPDATE `tabBranch Sync Inbox` SET `status` = 'STAGE2_DONE' WHERE `event_id` = %s",
			(ev["event_id"],),
		)
		frappe.db.commit()

		# Re-deliver identical event -> DUPLICATE_ACK, existing status preserved!
		code2, resp2 = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [ev]}
		)
		self.assertEqual(code2, 200)
		self.assertEqual(resp2["status"], "OK")
		self.assertEqual(resp2["summary"], {"total": 1, "accepted": 0, "duplicate": 1, "rejected": 0})
		self.assertEqual(resp2["results"][0]["status"], "DUPLICATE_ACK")
		self.assertEqual(resp2["results"][0]["inbox_status"], "STAGE2_DONE")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev["event_id"], "status"), "STAGE2_DONE")

		# Re-deliver same event_id with altered payload -> REJECTED (EVENT_ID_CONFLICT)
		tampered = {**ev, "payload": {"doc": {**ev["payload"]["doc"], "grand_total": 777.0}}}
		code3, resp3 = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [tampered]}
		)
		self.assertEqual(code3, 200)
		self.assertEqual(resp3["status"], "REJECTED")
		self.assertEqual(resp3["results"][0]["status"], "REJECTED")
		self.assertEqual(resp3["results"][0]["error_code"], "EVENT_ID_CONFLICT")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev["event_id"], "status"), "STAGE2_DONE")

	# ------------------------------------------------------------------
	# Test 5: Same sequence number from different branches
	# ------------------------------------------------------------------
	def test_05_same_sequence_number_from_different_branches(self) -> None:
		ev_b1 = self._make_event(branch_id=self.branch_1, branch_seq_id=4001)
		ev_b2 = self._make_event(branch_id=self.branch_2, branch_seq_id=4001)

		code1, resp1 = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [ev_b1]}
		)
		code2, resp2 = self._call_batch_endpoint(
			self.branch_2, self.secret_2, {"branch_id": self.branch_2, "events": [ev_b2]}
		)
		self.assertEqual(code1, 200)
		self.assertEqual(code2, 200)
		self.assertEqual(resp1["results"][0]["status"], "ACCEPTED")
		self.assertEqual(resp2["results"][0]["status"], "ACCEPTED")

		rows = frappe.db.sql(
			"""
			SELECT event_id, branch_id, branch_seq_id
			FROM `tabBranch Sync Inbox`
			WHERE event_id IN (%s, %s)
			ORDER BY branch_id ASC
			""",
			(ev_b1["event_id"], ev_b2["event_id"]),
			as_dict=True,
		)
		self.assertEqual(len(rows), 2)
		self.assertEqual({(r["branch_id"], int(r["branch_seq_id"])) for r in rows}, {(self.branch_1, 4001), (self.branch_2, 4001)})

	# ------------------------------------------------------------------
	# Test 6: Duplicate sequence number within the same branch
	# ------------------------------------------------------------------
	def test_06_duplicate_sequence_number_within_same_branch(self) -> None:
		# Across separate requests
		ev1 = self._make_event(branch_seq_id=6001)
		ev2_same_seq = self._make_event(branch_seq_id=6001)

		code1, resp1 = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [ev1]}
		)
		self.assertEqual(code1, 200)
		self.assertEqual(resp1["results"][0]["status"], "ACCEPTED")

		code2, resp2 = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [ev2_same_seq]}
		)
		self.assertEqual(code2, 200)
		self.assertEqual(resp2["status"], "REJECTED")
		self.assertEqual(resp2["results"][0]["status"], "REJECTED")
		self.assertEqual(resp2["results"][0]["error_code"], "DUPLICATE_BRANCH_SEQ_ID")
		self.assertFalse(frappe.db.exists("Branch Sync Inbox", ev2_same_seq["event_id"]))
		self.assertTrue(frappe.db.exists("Branch Sync Inbox", ev1["event_id"]))

		# Within the same batch (verify input-order winner even when second event_id < first event_id)
		ev_z = self._make_event(event_id=self._new_event_id("ZZZ"), branch_seq_id=6002)
		ev_a = self._make_event(event_id=self._new_event_id("AAA"), branch_seq_id=6002)
		code3, resp3 = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [ev_z, ev_a]}
		)
		self.assertEqual(code3, 200)
		self.assertEqual(resp3["status"], "PARTIAL")
		self.assertEqual(resp3["results"][0]["status"], "ACCEPTED")
		self.assertEqual(resp3["results"][0]["event_id"], ev_z["event_id"])
		self.assertEqual(resp3["results"][1]["status"], "REJECTED")
		self.assertEqual(resp3["results"][1]["error_code"], "DUPLICATE_BRANCH_SEQ_ID")
		self.assertTrue(frappe.db.exists("Branch Sync Inbox", ev_z["event_id"]))
		self.assertFalse(frappe.db.exists("Branch Sync Inbox", ev_a["event_id"]))

	# ------------------------------------------------------------------
	# Test 7: Invalid event payloads and invalid batch envelopes
	# ------------------------------------------------------------------
	def test_07_invalid_event_payloads_and_batch_envelope_errors(self) -> None:
		# Batch-level errors -> HTTP 400
		code_json, resp_json = self._call_batch_endpoint(self.branch_1, self.secret_1, b"{not-json")
		self.assertEqual(code_json, 400)
		self.assertEqual(resp_json["error_code"], "INVALID_JSON")

		code_empty, resp_empty = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": []}
		)
		self.assertEqual(code_empty, 400)
		self.assertEqual(resp_empty["error_code"], "EMPTY_BATCH")

		code_missing, resp_missing = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1}
		)
		self.assertEqual(code_missing, 400)
		self.assertEqual(resp_missing["error_code"], "INVALID_EVENTS_LIST")

		code_big, resp_big = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [{}] * (MAX_BATCH_SIZE + 1)}
		)
		self.assertEqual(code_big, 400)
		self.assertEqual(resp_big["error_code"], "BATCH_TOO_LARGE")

		# Per-event payload validation errors -> all REJECTED, 0 DB rows written
		bad_events = [
			"not-a-dict",
			{"branch_seq_id": 7001, "event_type": "POS Invoice", "owner": self.cashier_1, "payload": {"doc": {"name": "X"}}},
			self._make_event(branch_seq_id=0),
			self._make_event(branch_seq_id=-10),
			{**self._make_event(branch_seq_id=7002), "branch_seq_id": True},
			{**self._make_event(branch_seq_id=7003), "event_type": "Unknown DocType"},
			{**self._make_event(branch_seq_id=7004), "owner": ""},
			{**self._make_event(branch_seq_id=7005), "owner": self.cashier_2},  # wrong branch user
			{**self._make_event(branch_seq_id=7006), "payload": {"no_doc_key": True}},
			{**self._make_event(branch_seq_id=7007), "source_doctype": "Sales Invoice"},  # mismatches doc.doctype
			{**self._make_event(branch_seq_id=7008), "posting_datetime": "not-a-datetime"},
			{**self._make_event(branch_seq_id=7009), "depends_on": [{"doctype": "POS Invoice", "name": "X", "required_stage": "BOGUS"}]},
		]
		expected_codes = [
			"INVALID_EVENT_FORMAT",
			"INVALID_EVENT_ID",
			"INVALID_BRANCH_SEQ_ID",
			"INVALID_BRANCH_SEQ_ID",
			"INVALID_BRANCH_SEQ_ID",
			"UNSUPPORTED_EVENT_TYPE",
			"INVALID_OWNER",
			"UNAUTHORIZED_USER",
			"INVALID_PAYLOAD",
			"INVALID_PAYLOAD",
			"INVALID_PAYLOAD",
			"INVALID_DEPENDENCY",
		]

		code, resp = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": bad_events}
		)
		self.assertEqual(code, 200)
		self.assertEqual(resp["status"], "REJECTED")
		self.assertEqual(resp["summary"], {"total": len(bad_events), "accepted": 0, "duplicate": 0, "rejected": len(bad_events)})
		self.assertEqual([r["error_code"] for r in resp["results"]], expected_codes)
		self.assertEqual(frappe.db.count("Branch Sync Inbox", {"branch_id": self.branch_1}), 0)

	# ------------------------------------------------------------------
	# Test 8: Invalid branch identity & non-cloud server guard
	# ------------------------------------------------------------------
	def test_08_invalid_branch_identity_and_cloud_role_guard(self) -> None:
		ev = self._make_event(branch_seq_id=8001)
		payload = {"branch_id": self.branch_1, "events": [ev]}

		# Live development.localhost has is_cloud=0 -> MUST reject with 403 NOT_CLOUD_SERVER
		code_nc, resp_nc = self._call_batch_endpoint(
			self.branch_1, self.secret_1, payload, as_cloud=False
		)
		self.assertEqual(code_nc, 403)
		self.assertEqual(resp_nc["error_code"], "NOT_CLOUD_SERVER")

		# Missing HMAC headers -> 401
		code_mh, resp_mh = self._call_batch_endpoint(
			self.branch_1, self.secret_1, payload, headers_override={}
		)
		self.assertEqual(code_mh, 401)
		self.assertEqual(resp_mh["error_code"], "MISSING_AUTH_HEADERS")

		# Invalid timestamp -> 401
		code_ts, resp_ts = self._call_batch_endpoint(
			self.branch_1,
			self.secret_1,
			payload,
			headers_override={"X-Branch-ID": self.branch_1, "X-Timestamp": "not-an-int", "X-Signature": "abc"},
		)
		self.assertEqual(code_ts, 401)
		self.assertEqual(resp_ts["error_code"], "INVALID_TIMESTAMP")

		# Unknown/unregistered branch -> 401
		code_ub, resp_ub = self._call_batch_endpoint(
			f"UNKNOWN_BR_{self._run_tag}", "fake_secret", payload
		)
		self.assertEqual(code_ub, 401)
		self.assertEqual(resp_ub["error_code"], "UNAUTHORIZED_BRANCH")

		# Wrong HMAC signature -> 401
		code_sig, resp_sig = self._call_batch_endpoint(
			self.branch_1, "wrong-secret", payload
		)
		self.assertEqual(code_sig, 401)
		self.assertEqual(resp_sig["error_code"], "INVALID_SIGNATURE")

		# Top-level batch branch_id mismatches authenticated X-Branch-ID -> 403
		code_bm, resp_bm = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_2, "events": [ev]}
		)
		self.assertEqual(code_bm, 403)
		self.assertEqual(resp_bm["error_code"], "BRANCH_ID_MISMATCH")

		# Per-event branch_id mismatches authenticated X-Branch-ID -> per-event REJECTED
		forged_ev = self._make_event(branch_id=self.branch_2, branch_seq_id=8002, owner=self.cashier_1)
		code_evb, resp_evb = self._call_batch_endpoint(
			self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [forged_ev]}
		)
		self.assertEqual(code_evb, 200)
		self.assertEqual(resp_evb["status"], "REJECTED")
		self.assertEqual(resp_evb["results"][0]["error_code"], "BRANCH_ID_MISMATCH")
		self.assertEqual(frappe.db.count("Branch Sync Inbox", {"branch_id": self.branch_1}), 0)
		self.assertEqual(frappe.db.count("Branch Sync Inbox", {"branch_id": self.branch_2}), 0)

	# ------------------------------------------------------------------
	# Test 9: Partial batch failure policy
	# ------------------------------------------------------------------
	def test_09_partial_batch_failure_policy(self) -> None:
		valid_1 = self._make_event(branch_seq_id=9001)
		invalid_payload = {**self._make_event(branch_seq_id=9002), "payload": {"missing_doc": 1}}
		dup_of_valid_1 = dict(valid_1)
		wrong_branch = self._make_event(branch_id=self.branch_2, branch_seq_id=9003, owner=self.cashier_1)
		valid_2 = self._make_event(branch_seq_id=9004)

		code, resp = self._call_batch_endpoint(
			self.branch_1,
			self.secret_1,
			{
				"branch_id": self.branch_1,
				"events": [valid_1, invalid_payload, dup_of_valid_1, wrong_branch, valid_2],
			},
		)
		self.assertEqual(code, 200)
		self.assertEqual(resp["status"], "PARTIAL")
		self.assertEqual(resp["summary"], {"total": 5, "accepted": 2, "duplicate": 1, "rejected": 2})
		self.assertEqual(
			[r["status"] for r in resp["results"]],
			["ACCEPTED", "REJECTED", "DUPLICATE_ACK", "REJECTED", "ACCEPTED"],
		)
		self.assertEqual(resp["results"][1]["error_code"], "INVALID_PAYLOAD")
		self.assertEqual(resp["results"][3]["error_code"], "BRANCH_ID_MISMATCH")

		# Valid events durably persisted; rejected events absent
		frappe.db.rollback()
		self.assertTrue(frappe.db.exists("Branch Sync Inbox", valid_1["event_id"]))
		self.assertTrue(frappe.db.exists("Branch Sync Inbox", valid_2["event_id"]))
		self.assertFalse(frappe.db.exists("Branch Sync Inbox", invalid_payload["event_id"]))
		self.assertFalse(frappe.db.exists("Branch Sync Inbox", wrong_branch["event_id"]))

	# ------------------------------------------------------------------
	# Test 10: Concurrent duplicate reception across real MariaDB connections
	# ------------------------------------------------------------------
	def test_10_concurrent_duplicate_reception_real_multiconnection(self) -> None:
		import os

		site_name = frappe.local.site
		self.assertEqual(site_name, "development.localhost")
		sites_path = os.path.abspath(frappe.local.sites_path)

		e1 = self._make_event(branch_seq_id=10001)
		e2 = self._make_event(branch_seq_id=10002)
		e3 = self._make_event(branch_seq_id=10003)

		# Three different orderings to aggressively test L3 PK ordering & deadlock immunity
		batches = [
			{"branch_id": self.branch_1, "events": [e1, e2, e3]},
			{"branch_id": self.branch_1, "events": [e3, e1, e2]},
			{"branch_id": self.branch_1, "events": [e2, e3, e1]},
		]

		barrier = threading.Barrier(len(batches))
		thread_outputs: list[dict] = [None] * len(batches)  # type: ignore[list-item]
		thread_codes: list[int] = [0] * len(batches)
		thread_errors: list[BaseException] = []

		def _worker(slot: int, payload: dict) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				raw = json.dumps(payload).encode("utf-8")
				ts = str(int(time.time()))
				sig = compute_batch_signature(self.branch_1, ts, raw, self.secret_1)
				frappe.local.request = _FakeRequest(
					{"X-Branch-ID": self.branch_1, "X-Timestamp": ts, "X-Signature": sig},
					raw,
				)
				frappe.local.response = {}
				barrier.wait(timeout=15)
				res = receive_sync_batch()
				thread_outputs[slot] = res
				thread_codes[slot] = int(frappe.local.response.get("http_status_code", 200))
			except BaseException as exc:
				thread_errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
			threads = [
				threading.Thread(target=_worker, args=(i, batches[i]), name=f"s1-conc-{i}")
				for i in range(len(batches))
			]
			for t in threads:
				t.start()
			for t in threads:
				t.join(timeout=30)

		self.assertEqual(thread_errors, [], f"Unexpected concurrency errors: {thread_errors}")
		self.assertEqual(thread_codes, [200, 200, 200])
		for out in thread_outputs:
			self.assertIsNotNone(out)
			self.assertEqual(out["status"], "OK")

		# Across all 3 concurrent requests, each event_id must be ACCEPTED exactly once and DUPLICATE_ACK twice
		statuses_by_event: dict[str, list[str]] = {e1["event_id"]: [], e2["event_id"]: [], e3["event_id"]: []}
		for out in thread_outputs:
			for r in out["results"]:
				statuses_by_event[r["event_id"]].append(r["status"])

		for eid, statuses in statuses_by_event.items():
			self.assertEqual(
				sorted(statuses),
				["ACCEPTED", "DUPLICATE_ACK", "DUPLICATE_ACK"],
				f"Unexpected concurrent statuses for {eid}: {statuses}",
			)

		frappe.db.rollback()
		self.assertEqual(frappe.db.count("Branch Sync Inbox", {"branch_id": self.branch_1}), 3)

	# ------------------------------------------------------------------
	# Test 11: Transaction rollback & premature commit protection
	# ------------------------------------------------------------------
	def test_11_transaction_rollback_and_no_premature_commit_before_ack(self) -> None:
		ev1 = self._make_event(
			branch_seq_id=11001,
			doc_extra={"custom_pos_opening_entry": f"{self.branch_1}-POE-ROLLBACK"},
		)
		ev2 = self._make_event(
			branch_seq_id=11002,
			doc_extra={"custom_pos_opening_entry": f"{self.branch_1}-POE-ROLLBACK"},
		)

		# Case A: Mid-transaction failure AFTER Inbox inserts -> full rollback + HTTP 500 (never OK!)
		with patch(
			"jk_sync.sync.stage1._persist_dependencies_for_accepted_events",
			side_effect=RuntimeError("Injected mid-transaction DB failure"),
		):
			code, resp = self._call_batch_endpoint(
				self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [ev1, ev2]}
			)

		self.assertEqual(code, 500)
		self.assertEqual(resp["status"], "ERROR")
		self.assertEqual(resp["error_code"], "BATCH_PERSISTENCE_ERROR")
		frappe.db.rollback()
		self.assertFalse(frappe.db.exists("Branch Sync Inbox", ev1["event_id"]))
		self.assertFalse(frappe.db.exists("Branch Sync Inbox", ev2["event_id"]))
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `branch_id` = %s", (self.branch_1,))[0][0],
			0,
		)

		# Case B: Unauthorized premature frappe.db.commit() inside Stage 1 tx is blocked & rolled back
		def _illegal_inner_commit(*_args, **_kwargs):
			frappe.db.commit()
			return {}

		with patch(
			"jk_sync.sync.stage1._persist_dependencies_for_accepted_events",
			side_effect=_illegal_inner_commit,
		):
			code2, resp2 = self._call_batch_endpoint(
				self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": [ev1]}
			)

		self.assertEqual(code2, 500)
		self.assertEqual(resp2["status"], "ERROR")
		self.assertIn("Premature frappe.db.commit()", resp2["message"])
		frappe.db.rollback()
		self.assertFalse(frappe.db.exists("Branch Sync Inbox", ev1["event_id"]))

	# ------------------------------------------------------------------
	# Test 12: Zero ERPNext business processing + legacy endpoint preserved
	# ------------------------------------------------------------------
	def test_12_stage1_executes_zero_erpnext_processing_and_preserves_legacy_endpoint(self) -> None:
		watched_doctypes = (
			"POS Opening Entry",
			"POS Invoice",
			"POS Exchange",
			"POS Closing Entry",
			"Sales Invoice",
			"POS Invoice Merge Log",
			"GL Entry",
			"Stock Ledger Entry",
			"Payment Ledger Entry",
		)
		counts_before = {dt: frappe.db.count(dt) for dt in watched_doctypes}

		events = [
			self._make_event(branch_seq_id=12001, event_type="POS Opening"),
			self._make_event(branch_seq_id=12002, event_type="POS Invoice"),
			self._make_event(branch_seq_id=12003, event_type="POS Exchange"),
			self._make_event(branch_seq_id=12004, event_type="POS Closing"),
		]

		with (
			patch("jk_sync.handlers.pos_opening.handle_pos_opening") as mock_open,
			patch("jk_sync.handlers.pos_invoice.handle_pos_invoice") as mock_inv,
			patch("jk_sync.handlers.pos_exchange.handle_pos_exchange") as mock_exch,
			patch("jk_sync.handlers.pos_closing.handle_pos_closing") as mock_close,
			patch("jahan_kodak.api.pos_consolidation.consolidate_single_pos_invoice_in_tx") as mock_cons,
		):
			code, resp = self._call_batch_endpoint(
				self.branch_1, self.secret_1, {"branch_id": self.branch_1, "events": events}
			)
			self.assertEqual(code, 200)
			self.assertEqual(resp["status"], "OK")
			self.assertEqual(resp["summary"]["accepted"], 4)

			mock_open.assert_not_called()
			mock_inv.assert_not_called()
			mock_exch.assert_not_called()
			mock_close.assert_not_called()
			mock_cons.assert_not_called()

		counts_after = {dt: frappe.db.count(dt) for dt in watched_doctypes}
		self.assertEqual(counts_after, counts_before)

		# Verify legacy receive_sync_event() remains intact & preserves its 401 contract
		self.assertIn(receive_sync_event, frappe.whitelisted)
		prev_request = getattr(frappe.local, "request", None)
		prev_response = getattr(frappe.local, "response", None)
		frappe.local.request = _FakeRequest({}, b"{}")
		frappe.local.response = {}
		try:
			legacy_resp = receive_sync_event()
			self.assertEqual(frappe.local.response.get("http_status_code"), 401)
			self.assertEqual(legacy_resp.get("status"), "PERMANENT_FAILED")
		finally:
			if prev_request is None:
				if hasattr(frappe.local, "request"):
					delattr(frappe.local, "request")
			else:
				frappe.local.request = prev_request
			if prev_response is not None:
				frappe.local.response = prev_response

	# ------------------------------------------------------------------
	# Test 13: Concurrent conflicting seq_id & conflicting payload races
	# ------------------------------------------------------------------
	def test_13_concurrent_conflicting_seq_and_payload_races_real_multiconnection(self) -> None:
		import os

		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)

		# Race A: two different event_ids competing for the SAME (branch_1, seq=13001)
		seq_race_a = self._make_event(branch_seq_id=13001, doc_extra={"tag": "A"})
		seq_race_b = self._make_event(branch_seq_id=13001, doc_extra={"tag": "B"})

		# Race B: same event_id competing with two DIFFERENT payloads
		shared_eid = self._new_event_id("CONFLICT")
		hash_race_a = self._make_event(event_id=shared_eid, branch_seq_id=13002, doc_extra={"grand_total": 100.0})
		hash_race_b = self._make_event(event_id=shared_eid, branch_seq_id=13002, doc_extra={"grand_total": 999.0})

		payloads = [
			{"branch_id": self.branch_1, "events": [seq_race_a, hash_race_a]},
			{"branch_id": self.branch_1, "events": [seq_race_b, hash_race_b]},
		]

		barrier = threading.Barrier(2)
		outputs: list[dict] = [None, None]  # type: ignore[list-item]
		errors: list[BaseException] = []

		def _worker(slot: int, payload: dict) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				raw = json.dumps(payload).encode("utf-8")
				ts = str(int(time.time()))
				sig = compute_batch_signature(self.branch_1, ts, raw, self.secret_1)
				frappe.local.request = _FakeRequest(
					{"X-Branch-ID": self.branch_1, "X-Timestamp": ts, "X-Signature": sig},
					raw,
				)
				frappe.local.response = {}
				barrier.wait(timeout=15)
				outputs[slot] = receive_sync_batch()
			except BaseException as exc:
				errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
			threads = [threading.Thread(target=_worker, args=(i, payloads[i])) for i in range(2)]
			for t in threads:
				t.start()
			for t in threads:
				t.join(timeout=30)

		self.assertEqual(errors, [], f"Unexpected race errors: {errors}")

		seq_outcomes = sorted(
			(outputs[i]["results"][0]["status"], outputs[i]["results"][0].get("error_code"))
			for i in range(2)
		)
		hash_outcomes = sorted(
			(outputs[i]["results"][1]["status"], outputs[i]["results"][1].get("error_code"))
			for i in range(2)
		)
		self.assertEqual(seq_outcomes, [("ACCEPTED", None), ("REJECTED", "DUPLICATE_BRANCH_SEQ_ID")])
		self.assertEqual(hash_outcomes, [("ACCEPTED", None), ("REJECTED", "EVENT_ID_CONFLICT")])

		frappe.db.rollback()
		self.assertEqual(frappe.db.count("Branch Sync Inbox", {"branch_id": self.branch_1}), 2)

