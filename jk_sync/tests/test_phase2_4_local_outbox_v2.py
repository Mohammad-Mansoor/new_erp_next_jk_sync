"""Phase 2.4 tests: Local Outbox V2 batching, monotonic seq_id, SKIP LOCKED concurrency,
fenced leases, expired-lease recovery, gzip/HMAC Stage 1 integration, and retry safety.

All tests target `development.localhost` exclusively and NEVER modify persistent
`Branch Sync Config` (`is_cloud=0`, `sync_v2_enabled=0`). All disposable records
are deleted in `tearDown()` so baseline table counts remain exact.
"""

from __future__ import annotations

import gzip
import json
import threading
import uuid
from contextlib import contextmanager
from datetime import timedelta
from typing import Any
from unittest.mock import patch

import frappe
import requests
from frappe.tests.utils import FrappeTestCase
from frappe.utils import now_datetime

from jk_sync.api.receiver import receive_sync_batch
from jk_sync.sync import outbox as outbox_mod
from jk_sync.sync.outbox import (
	MAX_OUTBOX_BATCH_SIZE,
	OutboxRetryPolicy,
	claim_next_outbox_batch_v2,
	enqueue_event,
	enqueue_outbox_event_v2,
	process_outbox,
	recover_expired_outbox_leases,
	renew_outbox_batch_lease,
	run_outbox_v2_pass,
)


class _FakeHttpRequest:
	def __init__(self, headers: dict[str, str], raw_body: bytes) -> None:
		self.headers = headers
		self._raw_body = raw_body

	def get_data(self) -> bytes:
		return self._raw_body


class _MockHttpResponse:
	def __init__(self, status_code: int, payload: Any = None, text: str = "", headers: dict[str, str] | None = None) -> None:
		self.status_code = status_code
		self._payload = payload
		self.text = text or (json.dumps(payload) if payload is not None else "")
		self.headers = headers or {}

	def json(self) -> Any:
		if isinstance(self._payload, Exception):
			raise self._payload
		return self._payload


class TestPhase24LocalOutboxV2(FrappeTestCase):
	"""Comprehensive verification of Local Outbox V2 on `development.localhost`."""

	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.db.rollback()

		self._site_name = frappe.local.site
		self._sites_path = frappe.local.sites_path
		self._tag = uuid.uuid4().hex[:8].upper()
		self.prefix = f"EVT-OBV2-{self._tag}"
		self.branch_id = f"TOB2_{self._tag}"
		self.api_key = f"key_{self._tag}"
		self.api_secret = f"super_secret_{self._tag}_XYZ"
		self.cashier = f"obv2_{self._tag.lower()}@example.com"

		self._created_event_ids: list[str] = []
		self._error_log_cutoff = now_datetime()

		frappe.get_doc(
			{
				"doctype": "Cloud Branch Master",
				"branch_id": self.branch_id,
				"api_key": self.api_key,
				"api_secret": self.api_secret,
			}
		).insert(ignore_permissions=True)

		frappe.get_doc(
			{
				"doctype": "User",
				"email": self.cashier,
				"first_name": "OBV2",
				"last_name": self._tag,
				"enabled": 1,
				"send_welcome_email": 0,
				"branch_id": self.branch_id,
				"roles": [{"role": "Sales User"}],
			}
		).insert(ignore_permissions=True)
		frappe.db.commit()

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		try:
			frappe.db.rollback()
		except Exception:
			pass

		event_ids = list(self._created_event_ids)
		rows_by_prefix = frappe.db.sql(
			"SELECT name FROM `tabBranch Sync Outbox` WHERE name LIKE %s",
			(f"{self.prefix}%",),
		)
		for (nm,) in rows_by_prefix:
			if nm not in event_ids:
				event_ids.append(nm)

		if event_ids:
			ph = ", ".join(["%s"] * len(event_ids))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Inbox` WHERE event_id IN ({ph})", tuple(event_ids))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Outbox` WHERE name IN ({ph})", tuple(event_ids))

		frappe.db.sql(
			"DELETE FROM `tabBranch Sync Inbox` WHERE branch_id = %s",
			(self.branch_id,),
		)
		frappe.db.sql(
			"DELETE FROM `tabCloud Branch Master` WHERE branch_id = %s",
			(self.branch_id,),
		)
		stage3_keys = [
			r[0]
			for r in frappe.db.sql(
				"SELECT group_key FROM `jk_sync_stage3_group` WHERE branch_id = %s",
				(self.branch_id,),
			)
		]
		if stage3_keys:
			ph = ", ".join(["%s"] * len(stage3_keys))
			frappe.db.sql(f"DELETE FROM `jk_sync_stage3_group` WHERE group_key IN ({ph})", tuple(stage3_keys))
		frappe.db.sql("DELETE FROM `jk_sync_branch_fairness` WHERE branch_id = %s", (self.branch_id,))
		frappe.db.sql("DELETE FROM `tabUser` WHERE name = %s", (self.cashier,))
		frappe.db.sql("DELETE FROM `tabHas Role` WHERE parent = %s", (self.cashier,))
		frappe.db.sql(
			"DELETE FROM `tabError Log` WHERE creation >= %s AND (method LIKE %s OR error LIKE %s)",
			(self._error_log_cutoff, "%Outbox%", f"%{self._tag}%"),
		)
		frappe.db.commit()

		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0)
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0)

	@contextmanager
	def _isolated_prefix_discovery(self):
		"""Run real idx_outbox_send SQL while filtering out unrelated pre-existing baseline rows."""
		real_discover = outbox_mod._discover_outbox_candidates_nonlocking

		def _filtered(*args, **kwargs):
			kwargs["limit"] = max(int(kwargs.get("limit", 100)), 500)
			rows = real_discover(*args, **kwargs)
			return [r for r in rows if r["name"].startswith(self.prefix)]

		with patch("jk_sync.sync.outbox._discover_outbox_candidates_nonlocking", side_effect=_filtered):
			yield

	def _branch_config(self, *, batch_size: int = 100, is_cloud: int = 0, sync_v2_enabled: int = 1) -> dict:
		return {
			"branch_id": self.branch_id,
			"cloud_url": "https://cloud.invalid.local",
			"api_key": self.api_key,
			"api_secret": self.api_secret,
			"is_cloud": is_cloud,
			"sync_v2_enabled": sync_v2_enabled,
			"batch_size": batch_size,
		}

	def _make_pos_payload(self, docname: str, *, doctype: str = "POS Invoice") -> dict:
		return {
			"doc": {
				"doctype": doctype,
				"name": docname,
				"posting_date": "2026-12-05",
				"posting_time": "12:00:00",
				"pos_opening_entry": f"POE-{self._tag}-1",
				"grand_total": 125.0,
			}
		}

	def _insert_v2(
		self,
		suffix: str,
		*,
		event_type: str = "POS Invoice",
		payload: dict | None = None,
		depends_on_json: list[dict] | None = None,
	) -> dict:
		eid = f"{self.prefix}-{suffix}"
		self._created_event_ids.append(eid)
		p = payload if payload is not None else self._make_pos_payload(f"INV-{self._tag}-{suffix}")
		res = enqueue_outbox_event_v2(
			event_type,
			p,
			depends_on_json=depends_on_json,
			event_id=eid,
			branch_id=self.branch_id,
		)
		frappe.db.set_value("Branch Sync Outbox", eid, "owner", self.cashier, update_modified=False)
		frappe.db.commit()
		return res

	def test_01_legacy_enqueue_and_process_unchanged_when_flag_disabled(self) -> None:
		eid = f"{self.prefix}-LEGACY-1"
		self._created_event_ids.append(eid)
		returned = enqueue_event(
			"POS Invoice",
			{"doc": {"doctype": "POS Invoice", "name": f"INV-{self._tag}-L1"}},
			depends_on=["OLD-EVT-DEP"],
			event_id=eid,
		)
		frappe.db.commit()
		self.assertEqual(returned, eid)
		row = frappe.db.get_value(
			"Branch Sync Outbox",
			eid,
			["seq_id", "migrated_v2", "depends_on", "depends_on_json", "status"],
			as_dict=True,
		)
		self.assertIsNone(row["seq_id"])
		self.assertEqual(int(row["migrated_v2"] or 0), 0)
		self.assertEqual(row["depends_on"], '["OLD-EVT-DEP"]')
		self.assertIsNone(row["depends_on_json"])
		self.assertEqual(row["status"], "PENDING")

		with patch("jk_sync.sync.outbox.is_outbox_v2_enabled", return_value=False):
			with patch("jk_sync.sync.outbox._legacy_process_outbox") as legacy_spy:
				out = process_outbox()
				self.assertIsNone(out)
				legacy_spy.assert_called_once()

	def test_02_enqueue_v2_allocates_monotonic_seq_and_extracts_metadata(self) -> None:
		r1 = self._insert_v2("SEQ-1")
		r2 = self._insert_v2(
			"SEQ-2",
			event_type="POS Closing",
			payload={
				"doc": {
					"doctype": "POS Closing Entry",
					"name": f"PCE-{self._tag}-1",
					"pos_opening_entry": f"POE-{self._tag}-1",
					"posting_date": "2026-12-05",
					"posting_time": "23:55:00",
				}
			},
			depends_on_json=[
				{
					"doctype": "POS Opening Entry",
					"name": f"POE-{self._tag}-1",
					"required_stage": "STAGE3_PROCESSED",
					"applies_to_stage": "STAGE2",
				}
			],
		)
		self.assertIsNotNone(r1["seq_id"])
		self.assertGreater(r2["seq_id"], r1["seq_id"])

		doc1 = frappe.get_doc("Branch Sync Outbox", r1["event_id"])
		self.assertEqual(doc1.source_doctype, "POS Invoice")
		self.assertEqual(doc1.source_docname, f"INV-{self._tag}-SEQ-1")
		self.assertEqual(doc1.business_key, f"POS Invoice::INV-{self._tag}-SEQ-1")
		self.assertEqual(doc1.pos_opening_entry, f"POE-{self._tag}-1")
		self.assertEqual(int(doc1.migrated_v2), 1)
		self.assertIsNone(doc1.merge_log_posting_date)

		doc2 = frappe.get_doc("Branch Sync Outbox", r2["event_id"])
		self.assertEqual(doc2.source_doctype, "POS Closing Entry")
		self.assertEqual(str(doc2.merge_log_posting_date), "2026-12-05")
		self.assertEqual(str(doc2.merge_log_posting_time), "23:55:00")
		self.assertIsNotNone(doc2.depends_on_json)

		eid3 = f"{self.prefix}-AUTO-3"
		self._created_event_ids.append(eid3)
		with patch("jk_sync.sync.outbox.is_outbox_v2_enabled", return_value=True):
			enqueue_event("POS Invoice", self._make_pos_payload(f"INV-{self._tag}-AUTO3"), event_id=eid3)
		frappe.db.commit()
		seq3 = frappe.db.get_value("Branch Sync Outbox", eid3, "seq_id")
		self.assertGreater(int(seq3), r2["seq_id"])

	def test_03_claim_batch_size_boundaries_and_ascending_seq_order(self) -> None:
		inserted = [self._insert_v2(f"C-{i:02d}") for i in range(5)]
		expected_seqs = [r["seq_id"] for r in inserted]

		with self._isolated_prefix_discovery():
			claimed_min = claim_next_outbox_batch_v2("w-clamp", batch_size=0)
			self.assertEqual(len(claimed_min), 1)
			self.assertEqual(claimed_min[0]["seq_id"], expected_seqs[0])
			self.assertEqual(claimed_min[0]["status"], "SENDING")
			self.assertEqual(int(claimed_min[0]["fence_version"]), 1)

			claimed_rest = claim_next_outbox_batch_v2("w-rest", batch_size=9999)
			self.assertEqual([r["seq_id"] for r in claimed_rest], expected_seqs[1:])
			self.assertLessEqual(len(claimed_rest), MAX_OUTBOX_BATCH_SIZE)

	def test_04_lazy_seq_allocation_on_legacy_row_and_preserved_across_retries(self) -> None:
		eid = f"{self.prefix}-LAZY-1"
		self._created_event_ids.append(eid)
		enqueue_event(
			"POS Invoice",
			self._make_pos_payload(f"INV-{self._tag}-LAZY1"),
			depends_on=["LEGACY-EVT-STRING-DEP"],
			use_v2=False,
			event_id=eid,
			branch_id=self.branch_id,
		)
		frappe.db.set_value("Branch Sync Outbox", eid, "owner", self.cashier, update_modified=False)
		frappe.db.commit()
		self.assertIsNone(frappe.db.get_value("Branch Sync Outbox", eid, "seq_id"))

		with self._isolated_prefix_discovery():
			claimed = claim_next_outbox_batch_v2("w-lazy", batch_size=MAX_OUTBOX_BATCH_SIZE)
		self.assertEqual(len(claimed), 1)
		self.assertEqual(claimed[0]["name"], eid)
		lazy_seq = claimed[0]["seq_id"]
		self.assertIsNotNone(lazy_seq)
		self.assertGreater(int(lazy_seq), 0)

		stage1_item, err = outbox_mod._build_stage1_event_payload(claimed[0], self.branch_id)
		self.assertIsNone(err)
		self.assertNotIn("depends_on", stage1_item)
		self.assertEqual(stage1_item["branch_seq_id"], int(lazy_seq))

		past = now_datetime() - timedelta(minutes=10)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Outbox` SET lease_expires_at = %s WHERE name = %s",
			(past, eid),
		)
		frappe.db.commit()
		recover_expired_outbox_leases()
		after_rec = frappe.db.get_value(
			"Branch Sync Outbox",
			eid,
			["seq_id", "status", "retry_count", "fence_version"],
			as_dict=True,
		)
		self.assertEqual(int(after_rec["seq_id"]), int(lazy_seq))
		self.assertEqual(after_rec["status"], "RETRY_SEND")
		self.assertEqual(int(after_rec["retry_count"]), 1)
		self.assertEqual(int(after_rec["fence_version"]), 2)

	def test_05_non_skip_on_rolled_back_seq_and_out_of_order_commit(self) -> None:
		eid_rb = f"{self.prefix}-RB"
		eid_a = f"{self.prefix}-A"
		eid_b = f"{self.prefix}-B"
		self._created_event_ids.extend([eid_rb, eid_a, eid_b])

		seq_rb = outbox_mod.allocate_local_outbox_seq_id()
		seq_a = outbox_mod.allocate_local_outbox_seq_id()
		seq_b = outbox_mod.allocate_local_outbox_seq_id()
		self.assertLess(seq_rb, seq_a)
		self.assertLess(seq_a, seq_b)

		site_name, sites_path = self._site_name, self._sites_path

		def _worker_a(barrier: threading.Barrier, delay_evt: threading.Event) -> None:
			frappe.init(site=site_name, sites_path=sites_path)
			frappe.connect()
			try:
				frappe.db.sql(
					"""
					INSERT INTO `tabBranch Sync Outbox`
					(name, creation, modified, modified_by, owner, event_id, seq_id, event_type, status, payload, migrated_v2, fence_version)
					VALUES (%s, NOW(), NOW(), 'Administrator', %s, %s, %s, 'POS Invoice', 'PENDING', %s, 1, 0)
					""",
					(eid_a, self.cashier, eid_a, seq_a, json.dumps(self._make_pos_payload(f"INV-{self._tag}-A"))),
				)
				barrier.wait(timeout=10)
				delay_evt.wait(timeout=10)
				frappe.db.commit()
			finally:
				frappe.destroy()

		barrier = threading.Barrier(2)
		delay_evt = threading.Event()
		t_a = threading.Thread(target=_worker_a, args=(barrier, delay_evt))
		t_a.start()
		try:
			barrier.wait(timeout=10)
			frappe.db.sql(
				"""
				INSERT INTO `tabBranch Sync Outbox`
				(name, creation, modified, modified_by, owner, event_id, seq_id, event_type, status, payload, migrated_v2, fence_version)
				VALUES (%s, NOW(), NOW(), 'Administrator', %s, %s, %s, 'POS Invoice', 'PENDING', %s, 1, 0)
				""",
				(eid_b, self.cashier, eid_b, seq_b, json.dumps(self._make_pos_payload(f"INV-{self._tag}-B"))),
			)
			frappe.db.commit()

			with self._isolated_prefix_discovery():
				pass1 = claim_next_outbox_batch_v2("w-pass1", batch_size=250)
			pass1_names = {r["name"] for r in pass1}
			self.assertIn(eid_b, pass1_names)
			self.assertNotIn(eid_a, pass1_names)
		finally:
			delay_evt.set()
			t_a.join(timeout=10)

		with self._isolated_prefix_discovery():
			pass2 = claim_next_outbox_batch_v2("w-pass2", batch_size=250)
		pass2_names = {r["name"] for r in pass2}
		self.assertIn(eid_a, pass2_names)

	def test_06_multi_worker_concurrent_claim_zero_double_claim(self) -> None:
		total = 40
		created = {self._insert_v2(f"CONC-{i:02d}")["event_id"] for i in range(total)}

		results: list[list[str]] = []
		errors: list[Exception] = []
		lock = threading.Lock()
		barrier = threading.Barrier(2)
		site_name, sites_path = self._site_name, self._sites_path

		def _claim_loop(wid: str) -> None:
			frappe.init(site=site_name, sites_path=sites_path)
			frappe.connect()
			mine: list[str] = []
			try:
				barrier.wait(timeout=10)
				while True:
					batch = claim_next_outbox_batch_v2(wid, batch_size=10)
					mine.extend(r["name"] for r in batch)
					if not batch:
						break
				with lock:
					results.append(mine)
			except Exception as exc:
				with lock:
					errors.append(exc)
			finally:
				frappe.destroy()

		with self._isolated_prefix_discovery():
			t1 = threading.Thread(target=_claim_loop, args=("cw-1",))
			t2 = threading.Thread(target=_claim_loop, args=("cw-2",))
			t1.start()
			t2.start()
			t1.join(timeout=20)
			t2.join(timeout=20)

		self.assertEqual(errors, [])
		self.assertEqual(len(results), 2)
		set1, set2 = set(results[0]), set(results[1])
		self.assertEqual(len(results[0]), len(set1))
		self.assertEqual(len(results[1]), len(set2))
		self.assertEqual(set1 & set2, set())
		self.assertEqual(set1 | set2, created)

	def test_07_lease_renewal_and_stale_worker_fencing_loss(self) -> None:
		r = self._insert_v2("FENCE-1")
		eid = r["event_id"]
		token1 = str(uuid.uuid4())
		with self._isolated_prefix_discovery():
			claimed = claim_next_outbox_batch_v2("w-orig", token1, batch_size=250)
		self.assertEqual(len(claimed), 1)
		stale_snapshot = dict(claimed[0])

		renewed = renew_outbox_batch_lease(claimed, "w-orig", token1, lease_seconds=120)
		self.assertEqual(int(renewed[0]["fence_version"]), 2)

		stale_outcome = [
			{
				"row": stale_snapshot,
				"status": "PROCESSED",
				"cloud_status": "PROCESSED",
				"completed_at": now_datetime(),
				"next_retry_at": None,
				"retry_count": 0,
				"error_log": None,
			}
		]
		apply_counts = outbox_mod._apply_outbox_outcomes_in_tx(stale_outcome, "w-orig", token1)
		self.assertEqual(apply_counts["fencing_lost"], 1)
		self.assertEqual(apply_counts["applied"], 0)
		live = frappe.db.get_value("Branch Sync Outbox", eid, ["status", "fence_version"], as_dict=True)
		self.assertEqual(live["status"], "SENDING")
		self.assertEqual(int(live["fence_version"]), 2)

	def test_08_expired_lease_recovery_with_live_skip_locked_worker(self) -> None:
		ids = [self._insert_v2(f"REC-{i}")["event_id"] for i in range(4)]
		locked_id = ids[0]
		exp = now_datetime() - timedelta(minutes=5)
		future_exp = now_datetime() + timedelta(minutes=5)
		unexpired_id = self._insert_v2("REC-UNEXP")["event_id"]

		for idx, eid in enumerate(ids):
			frappe.db.sql(
				"""
				UPDATE `tabBranch Sync Outbox`
				SET status = 'SENDING', locked_by = %s, claim_token = %s,
				    locked_at = NOW(), lease_expires_at = %s, fence_version = 1
				WHERE name = %s
				""",
				(f"dead-w-{idx}", f"tok-{idx}", exp, eid),
			)
		frappe.db.sql(
			"""
			UPDATE `tabBranch Sync Outbox`
			SET status = 'SENDING', locked_by = 'live-w', claim_token = 'live-tok',
			    locked_at = NOW(), lease_expires_at = %s, fence_version = 1
			WHERE name = %s
			""",
			(future_exp, unexpired_id),
		)
		frappe.db.commit()

		hold_barrier = threading.Barrier(2)
		release_evt = threading.Event()
		site_name, sites_path = self._site_name, self._sites_path

		def _hold_pk_lock() -> None:
			frappe.init(site=site_name, sites_path=sites_path)
			frappe.connect()
			try:
				frappe.db.begin()
				frappe.db.sql(
					"SELECT name FROM `tabBranch Sync Outbox` WHERE name = %s FOR UPDATE",
					(locked_id,),
				)
				hold_barrier.wait(timeout=10)
				release_evt.wait(timeout=10)
				frappe.db.rollback()
			finally:
				frappe.destroy()

		holder = threading.Thread(target=_hold_pk_lock)
		holder.start()
		try:
			hold_barrier.wait(timeout=10)
			rec = recover_expired_outbox_leases(scan_limit=50, max_rounds=3)
			self.assertGreaterEqual(rec["skipped_locked"], 1)
			self.assertGreaterEqual(rec["recovered"], 3)
		finally:
			release_evt.set()
			holder.join(timeout=10)

		for unlocked_id in ids[1:]:
			row = frappe.db.get_value(
				"Branch Sync Outbox",
				unlocked_id,
				["status", "locked_by", "claim_token", "lease_expires_at", "retry_count", "fence_version"],
				as_dict=True,
			)
			self.assertEqual(row["status"], "RETRY_SEND")
			self.assertIsNone(row["locked_by"])
			self.assertIsNone(row["claim_token"])
			self.assertIsNone(row["lease_expires_at"])
			self.assertEqual(int(row["retry_count"]), 1)
			self.assertEqual(int(row["fence_version"]), 2)

		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", locked_id, "status"), "SENDING")
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", unexpired_id, "status"), "SENDING")

		rec2 = recover_expired_outbox_leases(scan_limit=50, max_rounds=3)
		self.assertEqual(rec2["recovered"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", locked_id, "status"), "RETRY_SEND")

	def test_09_payload_byte_limit_chunk_splitting_and_oversized_event(self) -> None:
		small_ids = [self._insert_v2(f"SZ-{i}")["event_id"] for i in range(4)]
		huge_eid = self._insert_v2(
			"SZ-HUGE",
			payload={"doc": {"doctype": "POS Invoice", "name": f"INV-{self._tag}-HUGE", "blob": "X" * 5000}},
		)["event_id"]

		rows = frappe.db.sql(
			f"""
			SELECT name, event_id, seq_id, branch_id, event_type, owner, status,
			       source_doctype, source_docname, merge_log_posting_date,
			       merge_log_posting_time, payload, depends_on_json, fence_version, retry_count
			FROM `tabBranch Sync Outbox`
			WHERE name IN ({", ".join(["%s"] * 5)})
			ORDER BY seq_id ASC
			""",
			tuple(small_ids + [huge_eid]),
			as_dict=True,
		)
		chunks, invalid = outbox_mod._pack_stage1_chunks(
			rows,
			self.branch_id,
			max_payload_bytes=750,
			max_batch_size=100,
		)
		self.assertEqual([r["name"] for r, _ in invalid], [huge_eid])
		self.assertGreaterEqual(len(chunks), 2)
		packed_names = [r["name"] for ch in chunks for r in ch["rows"]]
		self.assertEqual(packed_names, small_ids)

	def _real_stage1_post_adapter(self, url: str, data: bytes, headers: dict, timeout: Any) -> _MockHttpResponse:
		self.assertTrue(url.endswith("/api/method/jk_sync.api.receiver.receive_sync_batch"))
		fake_req = _FakeHttpRequest(headers=headers, raw_body=data)
		frappe.local.response = {"http_status_code": 200}
		with patch("jk_sync.sync.stage1.frappe.request", fake_req, create=True):
			with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
				body = receive_sync_batch()
		http_code = int(frappe.local.response.get("http_status_code", 200))
		return _MockHttpResponse(http_code, {"message": body})

	def test_10_gzip_hmac_end_to_end_with_stage1_receive_sync_batch(self) -> None:
		eids = [self._insert_v2(f"E2E-{i}")["event_id"] for i in range(5)]
		captured_headers: list[dict] = []
		real_adapter = self._real_stage1_post_adapter

		def _spy_post(session_self, url, data=None, headers=None, timeout=None):
			captured_headers.append(dict(headers or {}))
			raw_json = gzip.decompress(data) if (headers or {}).get("Content-Encoding") == "gzip" else data
			parsed = json.loads(raw_json.decode("utf-8"))
			self.assertEqual(parsed["branch_id"], self.branch_id)
			return real_adapter(url, data, headers, timeout)

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config(batch_size=100)):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", new=_spy_post):
					metrics = run_outbox_v2_pass(batch_size=100, use_gzip=True)

		self.assertEqual(metrics["batches"], 1)
		self.assertEqual(metrics["http_requests"], 1)
		self.assertEqual(metrics["sent_awaiting"], 5)
		self.assertEqual(captured_headers[0]["Content-Encoding"], "gzip")
		self.assertEqual(captured_headers[0]["X-Branch-ID"], self.branch_id)

		for eid in eids:
			ob = frappe.db.get_value(
				"Branch Sync Outbox",
				eid,
				["status", "cloud_status", "locked_by", "claim_token", "lease_expires_at"],
				as_dict=True,
			)
			self.assertEqual(ob["status"], "SENT_AWAITING_PROCESSING")
			self.assertEqual(ob["cloud_status"], "RECEIVED")
			self.assertIsNone(ob["locked_by"])
			self.assertIsNone(ob["claim_token"])
			self.assertIsNone(ob["lease_expires_at"])

			inbox = frappe.db.get_value(
				"Branch Sync Inbox",
				{"branch_id": self.branch_id, "event_id": eid},
				["status", "branch_seq_id"],
				as_dict=True,
			)
			self.assertIsNotNone(inbox)
			self.assertEqual(inbox["status"], "RECEIVED")

	def test_11_end_to_end_partial_accept_and_per_event_rejection(self) -> None:
		good_eid = self._insert_v2("PART-OK")["event_id"]
		bad_eid = self._insert_v2("PART-BAD", payload={"broken": True})["event_id"]

		def _spy_post(session_self, url, data=None, headers=None, timeout=None):
			return self._real_stage1_post_adapter(url, data, headers, timeout)

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", new=_spy_post):
					metrics = run_outbox_v2_pass(batch_size=10)

		self.assertEqual(metrics["sent_awaiting"], 1)
		self.assertEqual(metrics["permanent_failed"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", good_eid, "status"), "SENT_AWAITING_PROCESSING")
		bad_row = frappe.db.get_value("Branch Sync Outbox", bad_eid, ["status", "cloud_status", "error_log"], as_dict=True)
		self.assertEqual(bad_row["status"], "PERMANENT_FAILED")
		self.assertEqual(bad_row["cloud_status"], "INVALID_PAYLOAD")
		self.assertIn("INVALID_PAYLOAD", bad_row["error_log"])

	def test_12_duplicate_ack_status_mapping(self) -> None:
		e_proc = self._insert_v2("DUP-PROC")["event_id"]
		e_blk = self._insert_v2("DUP-BLK")["event_id"]
		e_dlq = self._insert_v2("DUP-DLQ")["event_id"]
		e_rcv = self._insert_v2("DUP-RCV")["event_id"]

		mock_resp = _MockHttpResponse(
			200,
			{
				"message": {
					"status": "OK",
					"results": [
						{"event_id": e_proc, "status": "DUPLICATE_ACK", "inbox_status": "PROCESSED"},
						{"event_id": e_blk, "status": "DUPLICATE_ACK", "inbox_status": "BLOCKED_BY_DEPENDENCY"},
						{"event_id": e_dlq, "status": "DUPLICATE_ACK", "inbox_status": "DEAD_LETTER"},
						{"event_id": e_rcv, "status": "DUPLICATE_ACK", "inbox_status": "RECEIVED"},
					],
				}
			},
		)

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", return_value=mock_resp):
					metrics = run_outbox_v2_pass(batch_size=10)

		self.assertEqual(metrics["processed"], 1)
		self.assertEqual(metrics["blocked_cloud"], 1)
		self.assertEqual(metrics["dead_letter_cloud"], 1)
		self.assertEqual(metrics["sent_awaiting"], 1)
		self.assertIsNotNone(frappe.db.get_value("Branch Sync Outbox", e_proc, "completed_at"))
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_blk, "status"), "BLOCKED_CLOUD")
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_dlq, "status"), "DEAD_LETTER_CLOUD")
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_rcv, "status"), "SENT_AWAITING_PROCESSING")

	def test_13_network_timeout_circuit_breaker_and_retry_recovery(self) -> None:
		e1 = self._insert_v2("NET-1")
		e2 = self._insert_v2("NET-2")
		eid1, eid2 = e1["event_id"], e2["event_id"]

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config(batch_size=1)):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", side_effect=requests.Timeout("read timed out")):
					m1 = run_outbox_v2_pass(batch_size=1)

		self.assertEqual(m1["aborted_reason"], "NETWORK_ERROR")
		self.assertEqual(m1["batches"], 1)
		self.assertEqual(m1["retry_send"], 1)
		row1 = frappe.db.get_value(
			"Branch Sync Outbox",
			eid1,
			["status", "seq_id", "retry_count", "next_retry_at"],
			as_dict=True,
		)
		self.assertEqual(row1["status"], "RETRY_SEND")
		self.assertEqual(int(row1["seq_id"]), e1["seq_id"])
		self.assertEqual(int(row1["retry_count"]), 1)
		self.assertIsNotNone(row1["next_retry_at"])
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", eid2, "status"), "PENDING")

		frappe.db.sql(
			"UPDATE `tabBranch Sync Outbox` SET next_retry_at = %s WHERE name = %s",
			(now_datetime() - timedelta(seconds=10), eid1),
		)
		frappe.db.commit()

		def _spy_post(session_self, url, data=None, headers=None, timeout=None):
			return self._real_stage1_post_adapter(url, data, headers, timeout)

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", new=_spy_post):
					m2 = run_outbox_v2_pass(batch_size=10)

		self.assertEqual(m2["sent_awaiting"], 2)
		self.assertEqual(
			int(frappe.db.get_value("Branch Sync Inbox", {"event_id": eid1}, "branch_seq_id")),
			e1["seq_id"],
		)

	def test_14_http_401_403_503_malformed_and_secret_redaction(self) -> None:
		e_auth = self._insert_v2("ERR-401")["event_id"]
		resp_401 = _MockHttpResponse(
			401,
			{"message": {"error_code": "INVALID_SIGNATURE", "message": "Bad X-Signature: deadbeef1234 Authorization: Bearer tok9999"}},
		)
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", return_value=resp_401):
					m = run_outbox_v2_pass(batch_size=1)
		self.assertEqual(m["aborted_reason"], "HTTP_401")
		self.assertEqual(m["permanent_failed"], 1)
		err_log = frappe.db.get_value("Branch Sync Outbox", e_auth, "error_log")
		self.assertNotIn("deadbeef1234", err_log)
		self.assertNotIn("tok9999", err_log)
		self.assertIn("[REDACTED]", err_log)

		e_notcloud = self._insert_v2("ERR-403-NC")["event_id"]
		resp_nc = _MockHttpResponse(403, {"error_code": "NOT_CLOUD_SERVER", "message": "Not cloud"})
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", return_value=resp_nc):
					m = run_outbox_v2_pass(batch_size=1)
		self.assertEqual(m["retry_send"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_notcloud, "status"), "RETRY_SEND")
		frappe.db.set_value("Branch Sync Outbox", e_notcloud, "status", "PROCESSED", update_modified=False)
		frappe.db.commit()

		e_503 = self._insert_v2("ERR-503")["event_id"]
		resp_503 = _MockHttpResponse(503, None, text="Service Unavailable")
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", return_value=resp_503):
					m = run_outbox_v2_pass(
						batch_size=1,
						retry_policy=OutboxRetryPolicy(max_transient_retries=1),
					)
		self.assertEqual(m["permanent_failed"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_503, "status"), "PERMANENT_FAILED")

		e_mal = self._insert_v2("ERR-MAL")["event_id"]
		resp_mal = _MockHttpResponse(200, ValueError("Invalid JSON"), text="<html>proxy error</html>")
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", return_value=resp_mal):
					m = run_outbox_v2_pass(batch_size=1)
		self.assertEqual(m["retry_send"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_mal, "status"), "RETRY_SEND")

	def test_15_bounded_pass_limits_and_cloud_config_guards(self) -> None:
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config(is_cloud=1)):
			m_cloud = run_outbox_v2_pass()
		self.assertEqual(m_cloud["aborted_reason"], "IS_CLOUD_SERVER")
		self.assertEqual(m_cloud["claimed"], 0)

		bad_cfg = self._branch_config()
		bad_cfg["api_secret"] = ""
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=bad_cfg):
			m_cfg = run_outbox_v2_pass()
		self.assertEqual(m_cfg["aborted_reason"], "INCOMPLETE_CONFIG")

		for i in range(5):
			self._insert_v2(f"BND-{i}")

		def _ok_post(session_self, url, data=None, headers=None, timeout=None):
			events = json.loads(gzip.decompress(data).decode("utf-8"))["events"]
			return _MockHttpResponse(
				200,
				{
					"message": {
						"status": "OK",
						"results": [
							{"event_id": ev["event_id"], "status": "ACCEPTED", "inbox_status": "RECEIVED"}
							for ev in events
						],
					}
				},
			)

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", new=_ok_post):
					m_bounded = run_outbox_v2_pass(batch_size=1, max_events=2, max_batches=2)

		self.assertEqual(m_bounded["batches"], 2)
		self.assertEqual(m_bounded["claimed"], 2)
		self.assertEqual(m_bounded["sent_awaiting"], 2)

	def test_16_api_key_optional_and_pos_opening_custom_field(self) -> None:
		"""A1/A2: api_key=None still passes Outbox V2 config checks; custom_pos_opening_entry is extracted."""
		ev_exch = self._insert_v2(
			"EXCH-CUST-OPEN",
			event_type="POS Exchange",
			payload={
				"doc": {
					"doctype": "POS Exchange",
					"name": f"{self.prefix}-EXCH-1",
					"custom_pos_opening_entry": f"{self.prefix}-OPEN-CUSTOM-1",
					"pos_invoice": f"{self.prefix}-INV-ORIG-1",
				}
			},
		)
		row = frappe.db.get_value(
			"Branch Sync Outbox",
			ev_exch["event_id"],
			["pos_opening_entry", "source_doctype", "source_docname"],
			as_dict=True,
		)
		self.assertEqual(row.pos_opening_entry, f"{self.prefix}-OPEN-CUSTOM-1")

		cfg_no_key = self._branch_config()
		cfg_no_key["api_key"] = None

		def _ok_post(session_self, url, data=None, headers=None, timeout=None):
			events = json.loads(gzip.decompress(data).decode("utf-8"))["events"]
			return _MockHttpResponse(
				200,
				{
					"message": {
						"status": "OK",
						"results": [
							{"event_id": ev["event_id"], "status": "ACCEPTED", "inbox_status": "RECEIVED"}
							for ev in events
						],
					}
				},
			)

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=cfg_no_key):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", new=_ok_post):
					m = run_outbox_v2_pass(batch_size=1)

		self.assertIsNone(m["aborted_reason"])
		self.assertEqual(m["sent_awaiting"], 1)

	def test_17_concurrent_enqueue_seq_allocation_no_duplicates(self) -> None:
		"""A3: Concurrent multi-thread enqueue_outbox_event_v2 calls produce unique monotonic seq_ids."""
		import os

		site_name = frappe.local.site
		sites_path = getattr(frappe.local, "sites_path", None) or os.path.abspath("sites")
		seqs: list[int] = []
		created: list[str] = []
		errors: list[str] = []
		lock = threading.Lock()

		def _enq(idx: int) -> None:
			frappe.init(site=site_name, sites_path=sites_path)
			frappe.connect()
			try:
				res = enqueue_outbox_event_v2(
					"POS Invoice",
					{"doc": {"doctype": "POS Invoice", "name": f"{self.prefix}-CONC-ENQ-{idx}"}},
					event_id=f"{self.prefix}-CONC-ENQ-{idx}",
				)
				frappe.db.commit()
				with lock:
					seqs.append(int(res["seq_id"]))
					created.append(res["event_id"])
			except Exception as exc:
				with lock:
					errors.append(repr(exc))
			finally:
				frappe.destroy()

		threads = [threading.Thread(target=_enq, args=(i,)) for i in range(8)]
		for t in threads:
			t.start()
		for t in threads:
			t.join(timeout=20)

		self._created_event_ids.extend(created)
		self.assertEqual(errors, [])
		self.assertEqual(len(seqs), 8)
		self.assertEqual(len(set(seqs)), 8)
		self.assertTrue(all(s > 0 for s in seqs))

	def test_18_exact_target_size_claim_and_4_worker_backlog_drain(self) -> None:
		"""A4: claim_next_outbox_batch_v2 locks at most target_size rows (no 2x over-locking) & 4 workers drain safely."""
		created = [self._insert_v2(f"FAIR-{i}")["event_id"] for i in range(16)]
		frappe.db.commit()

		with self._isolated_prefix_discovery():
			claimed = claim_next_outbox_batch_v2(worker_id="w-exact", batch_size=3, lease_seconds=60)
		self.assertEqual(len(claimed), 3)

		sending_count = frappe.db.sql(
			f"SELECT COUNT(*) FROM `tabBranch Sync Outbox` WHERE name IN ({', '.join(['%s'] * len(created))}) AND status = 'SENDING'",
			tuple(created),
		)[0][0]
		self.assertEqual(sending_count, 3)

		frappe.db.sql(
			f"UPDATE `tabBranch Sync Outbox` SET status='PENDING', locked_by=NULL, claim_token=NULL, lease_expires_at=NULL WHERE name IN ({', '.join(['%s'] * len(created))})",
			tuple(created),
		)
		frappe.db.commit()

		import os

		site_name = frappe.local.site
		sites_path = getattr(frappe.local, "sites_path", None) or os.path.abspath("sites")
		delivered_ids: list[str] = []
		errors: list[str] = []
		lock = threading.Lock()

		def _ok_post(session_self, url, data=None, headers=None, timeout=None):
			events = json.loads(gzip.decompress(data).decode("utf-8"))["events"]
			with lock:
				delivered_ids.extend(ev["event_id"] for ev in events)
			return _MockHttpResponse(
				200,
				{
					"message": {
						"status": "OK",
						"results": [
							{"event_id": ev["event_id"], "status": "ACCEPTED", "inbox_status": "RECEIVED"}
							for ev in events
						],
					}
				},
			)

		def _worker(idx: int) -> None:
			frappe.init(site=site_name, sites_path=sites_path)
			frappe.connect()
			try:
				run_outbox_v2_pass(worker_id=f"w4-{idx}", batch_size=4, max_events=16, max_batches=10)
			except Exception as exc:
				with lock:
					errors.append(repr(exc))
			finally:
				frappe.destroy()

		# Patches are applied ONCE in the main thread: entering/exiting patch() concurrently from
		# several threads can restore a stale wrapper onto the module and poison later tests.
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", new=_ok_post):
					threads = [threading.Thread(target=_worker, args=(i,)) for i in range(4)]
					for t in threads:
						t.start()
					for t in threads:
						t.join(timeout=30)

		self.assertEqual(errors, [])
		self.assertEqual(len(delivered_ids), 16)
		self.assertEqual(len(set(delivered_ids)), 16)

	def test_19_multi_chunk_lease_loss_clears_remaining_sending_chunks(self) -> None:
		"""A5: If chunk idx>0 fails renew_outbox_batch_lease, remaining chunks are cleaned from SENDING."""
		from jk_sync.db.tx import FencingLostError

		big_pad = "Z" * 12000
		for i in range(3):
			self._insert_v2(
				f"MC-{i}",
				payload={"doc": {"doctype": "POS Invoice", "name": f"{self.prefix}-MC-{i}", "pad": big_pad}},
			)
		frappe.db.commit()

		def _fail_renew(*args, **kwargs):
			raise FencingLostError(expected_rows=1, actual_rows=0, context="simulated-chunk-lease-loss")

		def _ok_post(session_self, url, data=None, headers=None, timeout=None):
			raw = data.decode("utf-8") if isinstance(data, (bytes, bytearray)) else data
			events = json.loads(raw)["events"]
			return _MockHttpResponse(
				200,
				{
					"message": {
						"status": "OK",
						"results": [
							{"event_id": ev["event_id"], "status": "ACCEPTED", "inbox_status": "RECEIVED"}
							for ev in events
						],
					}
				},
			)

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch("jk_sync.sync.outbox.renew_outbox_batch_lease", side_effect=_fail_renew):
					with patch.object(requests.Session, "post", new=_ok_post):
						m = run_outbox_v2_pass(batch_size=3, max_payload_bytes=16000, use_gzip=False)

		self.assertEqual(m["aborted_reason"], "LEASE_LOST")
		self.assertEqual(m["sent_awaiting"], 1)
		self.assertEqual(m["retry_send"], 2)
		leftover_sending = frappe.db.sql(
			"SELECT COUNT(*) FROM `tabBranch Sync Outbox` WHERE name LIKE %s AND status = 'SENDING'",
			(f"{self.prefix}%",),
		)[0][0]
		self.assertEqual(leftover_sending, 0)

	def test_20_legacy_v1_processing_safe_cutover_and_active_v1_fence(self) -> None:
		"""A6: V1 PROCESSING safe cutover respects active V1 lease, fresh V1 rows, stale V1 rows, and fenced mark_status."""
		from jk_sync.sync.outbox import V1_ACTIVE_LOCK_NAME, mark_status, recover_legacy_processing_outbox_rows
		from jk_sync.sync.runtime_locks import acquire_runtime_lease, release_runtime_lease

		stale_ev = self._insert_v2("V1-STALE")
		fresh_ev = self._insert_v2("V1-FRESH")
		now_db = outbox_mod._now_db_datetime()
		frappe.db.sql(
			"UPDATE `tabBranch Sync Outbox` SET status='PROCESSING', locked_by='v1-old', claim_token='tok-stale', locked_at=%s WHERE name=%s",
			(now_db - timedelta(minutes=15), stale_ev["event_id"]),
		)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Outbox` SET status='PROCESSING', locked_by='v1-live', claim_token='tok-fresh', locked_at=%s WHERE name=%s",
			(now_db - timedelta(seconds=10), fresh_ev["event_id"]),
		)
		frappe.db.commit()

		lease: dict | None = None
		try:
			m_off = recover_legacy_processing_outbox_rows(require_v2_enabled=True)
			self.assertTrue(m_off["deferred_v2_disabled"])
			self.assertEqual(m_off["recovered"], 0)

			lease = acquire_runtime_lease(
				V1_ACTIVE_LOCK_NAME, "v1-active-host", "tok-v1", lease_seconds=60, now_dt=now_db
			)
			self.assertTrue(lease["acquired"])
			with patch("jk_sync.sync.outbox.is_outbox_v2_enabled", return_value=True):
				m_v1 = recover_legacy_processing_outbox_rows(now_dt=now_db)
			self.assertTrue(m_v1["deferred_active_v1"])
			self.assertEqual(m_v1["recovered"], 0)

			release_runtime_lease(V1_ACTIVE_LOCK_NAME, "v1-active-host", "tok-v1", lease["fence_version"])
			lease = None
			with patch("jk_sync.sync.outbox.is_outbox_v2_enabled", return_value=True):
				m_rec = recover_legacy_processing_outbox_rows(stale_grace_seconds=300, now_dt=now_db)
			self.assertGreaterEqual(m_rec["recovered"], 1)

			stale_row = frappe.db.get_value(
				"Branch Sync Outbox", stale_ev["event_id"], ["status", "seq_id", "claim_token"], as_dict=True
			)
			fresh_row = frappe.db.get_value("Branch Sync Outbox", fresh_ev["event_id"], ["status"], as_dict=True)
			self.assertEqual(stale_row.status, "RETRY_SEND")
			self.assertEqual(int(stale_row.seq_id), int(stale_ev["seq_id"]))
			self.assertIsNone(stale_row.claim_token)
			self.assertEqual(fresh_row.status, "PROCESSING")

			mark_status(stale_ev["event_id"], "tok-stale", "PROCESSED")
			frappe.db.commit()
			self.assertEqual(frappe.db.get_value("Branch Sync Outbox", stale_ev["event_id"], "status"), "RETRY_SEND")
		finally:
			if lease and lease.get("acquired"):
				release_runtime_lease(V1_ACTIVE_LOCK_NAME, "v1-active-host", "tok-v1", lease["fence_version"])
			frappe.db.sql("DELETE FROM `jk_sync_runtime_lock` WHERE lock_name = %s", (V1_ACTIVE_LOCK_NAME,))
			frappe.db.commit()

	def test_21_http_413_split_429_400_duplicate_unknown_and_exception(self) -> None:
		"""A7: 413 splits recursively, 429 uses Retry-After, 400 is permanent, duplicate/unknown results & exceptions safe."""
		e413_a = self._insert_v2("HTTP413-A")["event_id"]
		e413_b = self._insert_v2("HTTP413-B")["event_id"]

		def _split_413_post(session_self, url, data=None, headers=None, timeout=None):
			events = json.loads(gzip.decompress(data).decode("utf-8"))["events"]
			if len(events) > 1:
				return _MockHttpResponse(413, {"message": {"error_code": "BATCH_TOO_LARGE"}})
			return _MockHttpResponse(
				200,
				{
					"message": {
						"status": "OK",
						"results": [{"event_id": events[0]["event_id"], "status": "ACCEPTED", "inbox_status": "RECEIVED"}],
					}
				},
			)

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", new=_split_413_post):
					m413 = run_outbox_v2_pass(batch_size=2)
		self.assertEqual(m413["sent_awaiting"], 2, msg=f"m413={m413}")
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e413_a, "status"), "SENT_AWAITING_PROCESSING")
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e413_b, "status"), "SENT_AWAITING_PROCESSING")

		e429 = self._insert_v2("HTTP429")["event_id"]
		resp429 = _MockHttpResponse(429, {"message": "Rate limited"}, headers={"Retry-After": "45"})
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", return_value=resp429):
					m429 = run_outbox_v2_pass(batch_size=1)
		self.assertEqual(m429["retry_send"], 1)
		row429 = frappe.db.get_value(
			"Branch Sync Outbox", e429, ["status", "error_category", "next_retry_at"], as_dict=True
		)
		self.assertEqual(row429.status, "RETRY_SEND")
		self.assertIsNotNone(row429.next_retry_at)
		frappe.db.sql("DELETE FROM `tabBranch Sync Outbox` WHERE name = %s", (e429,))
		frappe.db.commit()

		e400 = self._insert_v2("HTTP400")["event_id"]
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", return_value=_MockHttpResponse(400, {"message": "Bad Request"})):
					m400 = run_outbox_v2_pass(batch_size=1)
		self.assertEqual(m400["permanent_failed"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e400, "status"), "PERMANENT_FAILED")

		e_dup_res = self._insert_v2("HTTP-DUP-RES")["event_id"]
		resp_dup_res = _MockHttpResponse(
			200,
			{
				"message": {
					"status": "OK",
					"results": [
						{"event_id": e_dup_res, "status": "ACCEPTED", "inbox_status": "RECEIVED"},
						{"event_id": e_dup_res, "status": "REJECTED_RETRYABLE", "reason": "STALE_DUP"},
					],
				}
			},
		)
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", return_value=resp_dup_res):
					m_dup = run_outbox_v2_pass(batch_size=1)
		self.assertEqual(m_dup["retry_send"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_dup_res, "status"), "RETRY_SEND")
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_dup_res, "error_category"), "AMBIGUOUS_DUPLICATE_RESULT")
		frappe.db.sql("DELETE FROM `tabBranch Sync Outbox` WHERE name = %s", (e_dup_res,))
		frappe.db.commit()

		e_unk_res = self._insert_v2("HTTP-UNK-RES")["event_id"]
		resp_unk_res = _MockHttpResponse(
			200,
			{
				"message": {
					"status": "OK",
					"results": [
						{"event_id": "UNKNOWN-NONEXISTENT-ID", "status": "ACCEPTED"},
						{"event_id": e_unk_res, "status": "ACCEPTED", "inbox_status": "RECEIVED"},
					],
				}
			},
		)
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", return_value=resp_unk_res):
					m_unk = run_outbox_v2_pass(batch_size=1)
		self.assertEqual(m_unk["sent_awaiting"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", e_unk_res, "status"), "SENT_AWAITING_PROCESSING")

		e_exc = self._insert_v2("UNEXPECTED-EXC")["event_id"]
		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", side_effect=RuntimeError("boom-tls")):
					m_exc = run_outbox_v2_pass(batch_size=1)
		self.assertEqual(m_exc["retry_send"], 1)
		row_exc = frappe.db.get_value(
			"Branch Sync Outbox", e_exc, ["status", "last_error_summary", "error_history"], as_dict=True
		)
		self.assertEqual(row_exc.status, "RETRY_SEND")
		self.assertIn("boom-tls", row_exc.last_error_summary or "")
		self.assertTrue(bool(row_exc.error_history))

	def test_22_future_next_retry_at_deferral_non_starvation(self) -> None:
		"""A8: Older seq_id RETRY_SEND with next_retry_at > NOW() never starves newer eligible PENDING events."""
		deferred_ids = [self._insert_v2(f"DEF-{i}")["event_id"] for i in range(4)]
		ready_ids = [self._insert_v2(f"RDY-{i}")["event_id"] for i in range(3)]
		future_dt = outbox_mod._now_db_datetime() + timedelta(minutes=20)
		frappe.db.sql(
			f"UPDATE `tabBranch Sync Outbox` SET status = 'RETRY_SEND', next_retry_at = %s WHERE name IN ({', '.join(['%s'] * len(deferred_ids))})",
			(future_dt, *deferred_ids),
		)
		frappe.db.commit()

		def _ok_post(session_self, url, data=None, headers=None, timeout=None):
			events = json.loads(gzip.decompress(data).decode("utf-8"))["events"]
			return _MockHttpResponse(
				200,
				{
					"message": {
						"status": "OK",
						"results": [
							{"event_id": ev["event_id"], "status": "ACCEPTED", "inbox_status": "RECEIVED"}
							for ev in events
						],
					}
				},
			)

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config()):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", new=_ok_post):
					m = run_outbox_v2_pass(batch_size=3)

		self.assertEqual(m["claimed"], 3)
		self.assertEqual(m["sent_awaiting"], 3)
		for rid in ready_ids:
			self.assertEqual(frappe.db.get_value("Branch Sync Outbox", rid, "status"), "SENT_AWAITING_PROCESSING")
		for did in deferred_ids:
			self.assertEqual(frappe.db.get_value("Branch Sync Outbox", did, "status"), "RETRY_SEND")

	def test_23_gzip_passes_real_frappe_make_form_dict_and_api_handle(self) -> None:
		"""Regression: gzipped Stage 1 batches must not trigger JSONDecodeError in frappe.app.make_form_dict()."""
		from urllib.parse import urlparse
		from werkzeug.test import EnvironBuilder
		from werkzeug.wrappers import Request as WerkzeugRequest
		import frappe.api as frappe_api
		import frappe.app as frappe_app

		eid = self._insert_v2("GZIP-MW")["event_id"]
		captured: list[dict] = []

		def _real_middleware_post(session_self, url, data=None, headers=None, timeout=None):
			captured.append(dict(headers or {}))
			parsed_url = urlparse(url)
			builder = EnvironBuilder(
				path=parsed_url.path,
				method="POST",
				data=data,
				headers=headers,
			)
			req = WerkzeugRequest(builder.get_environ())
			prev_req = getattr(frappe.local, "request", None)
			prev_resp = getattr(frappe.local, "response", None)
			prev_form = getattr(frappe.local, "form_dict", None)
			frappe.local.request = req
			frappe.local.response = frappe._dict({"http_status_code": 200})
			try:
				# Exercise the exact Frappe middleware function that crashed on gzip + application/json
				frappe_app.make_form_dict(req)
				with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
					resp_obj = frappe_api.handle(req)
				body_json = json.loads(resp_obj.get_data(as_text=True))
				return _MockHttpResponse(resp_obj.status_code, body_json)
			finally:
				frappe.local.request = prev_req
				frappe.local.response = prev_resp or frappe._dict()
				if prev_form is not None:
					frappe.local.form_dict = prev_form

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_config(batch_size=10)):
			with self._isolated_prefix_discovery():
				with patch.object(requests.Session, "post", new=_real_middleware_post):
					m = run_outbox_v2_pass(batch_size=10, use_gzip=True)

		self.assertEqual(captured[0]["Content-Encoding"], "gzip")
		self.assertEqual(captured[0]["Content-Type"], "application/octet-stream")
		self.assertEqual(m["sent_awaiting"], 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", eid, "status"), "SENT_AWAITING_PROCESSING")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "RECEIVED")

