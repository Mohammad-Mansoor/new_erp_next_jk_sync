"""Phase 2.2 (Step 6) End-to-End Integration, Renewed-Fencing, Dependency/Retry/DLQ,
Concurrency, and Isolated RQ Execution Tests on real MariaDB (`development.localhost`).

Exercises the full Stage 1 (`receive_sync_batch`) -> Stage 2 (`run_stage2_worker_pass`) ->
ERPNext document lifecycle across real MariaDB transactions without modifying persistent
`Branch Sync Config` (`is_cloud=0`, `sync_v2_enabled=0`), legacy `receive_sync_event()`,
`jahan_kodak`, or any of the 32 legacy Inbox rows.
"""

from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
import threading
import uuid
from datetime import datetime, timedelta
from unittest.mock import patch

import frappe
import pymysql
from frappe.tests.utils import FrappeTestCase
from frappe.utils.background_jobs import generate_qname, get_redis_conn
from rq import Queue, SimpleWorker

from jk_sync.api.receiver import receive_sync_batch
from jk_sync.db.tx import STAGE2_TIMEOUTS, FencingLostError
from jk_sync.sync.dependencies import (
	make_anchor_doc_key,
	process_dlq_propagation_batch,
)
from jk_sync.sync.stage1 import compute_batch_signature, ingest_sync_batch
from jk_sync.sync.stage2 import (
	claim_next_stage2_batch,
	make_stage2_worker_id,
	purge_expired_stage2_worker_leases,
	recover_expired_stage2_inbox_leases,
	release_stage2_worker_lease,
)
from jk_sync.sync.stage2_processor import (
	Stage2PermanentError,
	_execute_doctype_handler_in_tx as real_execute_doctype_handler_in_tx,
	process_claimed_stage2_event as real_process_claimed_stage2_event,
)
from jk_sync.sync.stage2_worker import (
	STAGE2_RQ_JOB_METHOD,
	Stage2RetryPolicy,
	enqueue_stage2_worker_pass,
	execute_stage2_worker_job,
	handle_claimed_stage2_event_failure,
	release_unprocessed_stage2_events,
	renew_stage2_batch_lease,
	run_stage2_worker_pass,
)

COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
POS_PROFILE_A = "Kabul Cash Register"
WAREHOUSE_A = "Kabul Center - JK"
WAREHOUSE_B = "Karteh Naw - JK"


class _FakeRequest:
	def __init__(self, headers: dict[str, str], raw_body: bytes) -> None:
		self.headers = headers
		self._raw_body = raw_body

	def get_data(self) -> bytes:
		return self._raw_body


class TestPhase22Stage2Integration(FrappeTestCase):
	"""Real-MariaDB end-to-end verification of Phase 2.2 Step 6 on development.localhost."""

	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.db.rollback()

		self._run_tag = uuid.uuid4().hex[:8].upper()
		self._branches: list[str] = []
		self._branch_secrets: dict[str, str] = {}
		self._users: list[str] = []
		self._items: list[str] = []
		self._event_ids: list[str] = []
		self._worker_ids: list[str] = []
		self._pos_openings: list[str] = []
		self._pos_invoices: list[str] = []
		self._pos_exchanges: list[str] = []
		self._pos_closings: list[str] = []

		self.branch_1, self.secret_1 = self._register_cloud_branch("B1")
		self.branch_2, self.secret_2 = self._register_cloud_branch("B2")
		self.branch_3, self.secret_3 = self._register_cloud_branch("B3")
		self.cashier_1 = self._create_cashier("c1", self.branch_1)
		self.cashier_2 = self._create_cashier("c2", self.branch_2)
		self.cashier_3 = self._create_cashier("c3", self.branch_3)
		self.item_a = self._create_item(f"_Test_S2S6_ItemA_{self._run_tag}")
		self.item_b = self._create_item(f"_Test_S2S6_ItemB_{self._run_tag}")
		frappe.db.commit()

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		else:
			frappe.db.rollback()

		if self._pos_closings:
			clos = tuple(self._pos_closings)
			frappe.db.sql("DELETE FROM `tabPOS Invoice Reference` WHERE `parent` IN %s", (clos,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry Detail` WHERE `parent` IN %s", (clos,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry Taxes` WHERE `parent` IN %s", (clos,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry` WHERE `name` IN %s", (clos,))

		if self._pos_exchanges:
			exchs = tuple(self._pos_exchanges)
			frappe.db.sql("DELETE FROM `tabPOS Exchange Item` WHERE `parent` IN %s", (exchs,))
			frappe.db.sql("DELETE FROM `tabPOS Exchange Payment` WHERE `parent` IN %s", (exchs,))
			frappe.db.sql("DELETE FROM `tabPOS Exchange` WHERE `name` IN %s", (exchs,))

		if self._pos_invoices:
			invs = tuple(self._pos_invoices)
			frappe.db.sql("DELETE FROM `tabPOS Invoice Item` WHERE `parent` IN %s", (invs,))
			frappe.db.sql("DELETE FROM `tabPacked Item` WHERE `parenttype` = 'POS Invoice' AND `parent` IN %s", (invs,))
			frappe.db.sql("DELETE FROM `tabSales Invoice Payment` WHERE `parent` IN %s", (invs,))
			frappe.db.sql("DELETE FROM `tabSales Taxes and Charges` WHERE `parent` IN %s", (invs,))
			frappe.db.sql("DELETE FROM `tabPOS Invoice` WHERE `name` IN %s", (invs,))

		if self._pos_openings:
			opes = tuple(self._pos_openings)
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry Detail` WHERE `parent` IN %s", (opes,))
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry` WHERE `name` IN %s", (opes,))

		if self._items:
			its = tuple(self._items)
			frappe.db.sql("DELETE FROM `tabBin` WHERE `item_code` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabUOM Conversion Detail` WHERE `parent` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabItem Default` WHERE `parent` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabItem Price` WHERE `item_code` IN %s", (its,))
			frappe.db.sql("DELETE FROM `tabItem` WHERE `name` IN %s", (its,))

		frappe.db.sql("DELETE FROM `jk_sync_dlq_propagation` WHERE `root_docname` LIKE %s", (f"%{self._run_tag}%",))
		if self._event_ids:
			eids = tuple(self._event_ids)
			frappe.db.sql("DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` IN %s", (eids,))
			frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `event_id` IN %s", (eids,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s", (eids,))
		if self._branches:
			brs = tuple(self._branches)
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `jk_sync_branch_fairness` WHERE `branch_id` IN %s", (brs,))
			frappe.db.sql("DELETE FROM `jk_sync_branch_cursor` WHERE `branch_id` IN %s", (brs,))
			non_stock_keys = tuple(f"S3::NON_STOCK::{b}" for b in brs)
			frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE `group_key` IN %s", (non_stock_keys,))
		if self._worker_ids:
			frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` IN %s", (tuple(self._worker_ids),))
		frappe.db.sql("DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` LIKE %s", (f"%{self._run_tag}%",))

		for email in self._users:
			if frappe.db.exists("User", email):
				frappe.delete_doc("User", email, force=True, ignore_permissions=True)
		for br in self._branches:
			if frappe.db.exists("Cloud Branch Master", br):
				frappe.delete_doc("Cloud Branch Master", br, force=True, ignore_permissions=True)
			frappe.db.sql("DELETE FROM `__Auth` WHERE `doctype` = 'Cloud Branch Master' AND `name` = %s", (br,))

		frappe.db.commit()

		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0)
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0)

	# ------------------------------------------------------------------
	# Fixture & Stage 1 HTTP helpers
	# ------------------------------------------------------------------
	def _register_cloud_branch(self, label: str) -> tuple[str, str]:
		br = f"P22S6_{self._run_tag}_{label}"
		sec = f"sec_{br}"
		self._branches.append(br)
		self._branch_secrets[br] = sec
		if not frappe.db.exists("Cloud Branch Master", br):
			frappe.get_doc(
				{
					"doctype": "Cloud Branch Master",
					"branch_id": br,
					"api_key": f"key_{br}",
					"api_secret": sec,
				}
			).insert(ignore_permissions=True)
		return br, sec

	def _create_cashier(self, label: str, branch_id: str) -> str:
		email = f"p22s6_{label}_{self._run_tag.lower()}@example.com"
		self._users.append(email)
		if not frappe.db.exists("User", email):
			frappe.get_doc(
				{
					"doctype": "User",
					"email": email,
					"first_name": "P22S6",
					"last_name": label,
					"enabled": 1,
					"send_welcome_email": 0,
					"branch_id": branch_id,
					"roles": [{"role": "Sales User"}, {"role": "Accounts User"}],
				}
			).insert(ignore_permissions=True)
		return email

	def _create_item(self, item_code: str) -> str:
		self._items.append(item_code)
		if not frappe.db.exists("Item", item_code):
			frappe.get_doc(
				{
					"doctype": "Item",
					"item_code": item_code,
					"item_name": item_code,
					"item_group": "All Item Groups",
					"stock_uom": "Nos",
					"is_stock_item": 1,
					"is_sales_item": 1,
					"standard_rate": 100.0,
				}
			).insert(ignore_permissions=True)
		return item_code

	def _new_worker(self, label: str) -> str:
		wid = make_stage2_worker_id(f"P22S6-{self._run_tag}-{label}")
		self._worker_ids.append(wid)
		return wid

	def _new_event_id(self, prefix: str = "S6E") -> str:
		eid = f"{prefix}-{self._run_tag}-{uuid.uuid4().hex[:10]}"
		self._event_ids.append(eid)
		return eid

	def _cashier_for(self, branch_id: str) -> str:
		return {
			self.branch_1: self.cashier_1,
			self.branch_2: self.cashier_2,
			self.branch_3: self.cashier_3,
		}[branch_id]

	def _make_opening_event(self, *, branch_id: str, seq: int, suffix: str, event_id: str | None = None) -> dict:
		eid = event_id or self._new_event_id("OPE")
		if eid not in self._event_ids:
			self._event_ids.append(eid)
		user = self._cashier_for(branch_id)
		name = f"{branch_id}-OPE-{self._run_tag}-{suffix}"
		if name not in self._pos_openings:
			self._pos_openings.append(name)
		doc = {
			"doctype": "POS Opening Entry",
			"name": name,
			"company": COMPANY,
			"pos_profile": POS_PROFILE_A,
			"user": user,
			"period_start_date": "2026-10-22 08:00:00",
			"posting_date": "2026-10-22",
			"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 100.0}],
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
		opening_name: str | None,
		is_return: int = 0,
		return_against: str | None = None,
		items: list[dict] | None = None,
		event_id: str | None = None,
	) -> dict:
		eid = event_id or self._new_event_id("INV")
		if eid not in self._event_ids:
			self._event_ids.append(eid)
		user = self._cashier_for(branch_id)
		name = f"{branch_id}-PSINV-{self._run_tag}-{suffix}"
		if name not in self._pos_invoices:
			self._pos_invoices.append(name)
		qty_sign = -1 if is_return else 1
		use_items = items or [{"item_code": self.item_a, "qty": qty_sign * 1, "rate": 100.0, "warehouse": WAREHOUSE_A}]
		total = sum(float(r.get("qty", 1)) * float(r.get("rate", 100.0)) for r in use_items)
		doc: dict = {
			"doctype": "POS Invoice",
			"name": name,
			"company": COMPANY,
			"customer": CUSTOMER,
			"pos_profile": POS_PROFILE_A,
			"posting_date": "2026-10-22",
			"posting_time": "11:22:33",
			"set_posting_time": 1,
			"is_pos": 1,
			"is_return": is_return,
			"update_stock": 1,
			"currency": "AFN",
			"items": use_items,
			"payments": [{"mode_of_payment": "Cash", "amount": total}],
			"paid_amount": total,
			"grand_total": total,
		}
		if opening_name:
			doc["custom_pos_opening_entry"] = opening_name
		if return_against:
			doc["return_against"] = return_against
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
		original_invoice: str,
		return_invoice: str,
		replacement_invoice: str,
	) -> dict:
		eid = self._new_event_id("EXCH")
		user = self._cashier_for(branch_id)
		name = f"{branch_id}-EXCH-{self._run_tag}-{suffix}"
		self._pos_exchanges.append(name)
		doc = {
			"doctype": "POS Exchange",
			"name": name,
			"idempotency_key": f"IDEMP-{self._run_tag}-{suffix}",
			"original_invoice": original_invoice,
			"return_invoice": return_invoice,
			"replacement_invoice": replacement_invoice,
			"customer": CUSTOMER,
			"company": COMPANY,
			"pos_profile": POS_PROFILE_A,
			"status": "Completed",
			"return_total": 100.0,
			"replacement_total": 100.0,
			"difference": 0.0,
			"items": [
				{"type": "Return", "item_code": self.item_a, "qty": 1, "rate": 100.0, "amount": 100.0, "is_return": 1},
				{"type": "New Sale", "item_code": self.item_a, "qty": 1, "rate": 100.0, "amount": 100.0, "is_return": 0},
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
		opening_name: str,
		invoice_names: list[str],
	) -> dict:
		eid = self._new_event_id("CLO")
		user = self._cashier_for(branch_id)
		name = f"{branch_id}-CLO-{self._run_tag}-{suffix}"
		self._pos_closings.append(name)
		doc = {
			"doctype": "POS Closing Entry",
			"name": name,
			"company": COMPANY,
			"pos_profile": POS_PROFILE_A,
			"user": user,
			"pos_opening_entry": opening_name,
			"period_start_date": "2026-10-22 08:00:00",
			"period_end_date": "2026-10-22 18:00:00",
			"posting_date": "2026-10-22",
			"posting_time": "18:00:00",
			"grand_total": 100.0 * len(invoice_names),
			"net_total": 100.0 * len(invoice_names),
			"total_quantity": float(len(invoice_names)),
			"pos_transactions": [
				{"pos_invoice": inv, "posting_date": "2026-10-22", "customer": CUSTOMER, "grand_total": 100.0}
				for inv in invoice_names
			],
			"payment_reconciliation": [
				{"mode_of_payment": "Cash", "opening_amount": 100.0, "expected_amount": 200.0, "closing_amount": 200.0}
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
		events: list[dict],
		*,
		gzip_body: bool = False,
	) -> tuple[int, dict]:
		body_obj = {"branch_id": branch_id, "events": events}
		raw = json.dumps(body_obj).encode("utf-8")
		headers: dict[str, str] = {}
		if gzip_body:
			raw = gzip.compress(raw)
			headers["Content-Encoding"] = "gzip"
		ts = str(int(datetime(2026, 12, 3, 12, 0, 0).timestamp()))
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

	# ------------------------------------------------------------------
	# Critical Verification A — Renewed Fencing Tokens (Tests 1–4)
	# ------------------------------------------------------------------
	def test_01_renewed_fencing_token_passed_to_processor_and_completes(self) -> None:
		ev1 = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="RF1")
		ev2 = self._make_opening_event(branch_id=self.branch_1, seq=2, suffix="RF2")
		code, resp = self._send_stage1_batch(self.branch_1, [ev1, ev2])
		self.assertEqual((code, resp["status"]), (200, "OK"))

		t0 = datetime(2026, 12, 3, 18, 0, 0)
		clock_val = [t0]

		def _clock() -> datetime:
			return clock_val[0]

		observed_fences: dict[str, int] = {}

		def _spy_process(event_id, **kwargs):
			observed_fences[event_id] = int(kwargs["expected_fence_version"])
			out = real_process_claimed_stage2_event(event_id, **kwargs)
			# Advance +7s after each event so renewal MUST run before ev2 (lease_ttl=10, threshold=5)
			clock_val[0] = clock_val[0] + timedelta(seconds=7)
			return out

		with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=_spy_process):
			res = run_stage2_worker_pass(
				worker_id=self._new_worker("T01"),
				batch_size=2,
				lease_ttl_seconds=10,
				renew_threshold_seconds=5.0,
				max_duration_seconds=60.0,
				branch_ids=[self.branch_1],
				clock=_clock,
			)

		self.assertEqual(res.completed_count, 2)
		self.assertEqual(res.lease_renewals, 1)
		# ev1 processed with claim fence_version=1; ev2 processed with RENEWED fence_version=2 (NOT stale 1!)
		self.assertEqual(observed_fences[ev1["event_id"]], 1)
		self.assertEqual(observed_fences[ev2["event_id"]], 2)
		# Final fence_version on ev2 is 3 (0->1 claim, 1->2 renew, 2->3 complete)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev2["event_id"], "fence_version")), 3)
		self.assertEqual(frappe.db.count("POS Opening Entry", {"name": ev2["source_docname"]}), 1)

	def test_02_renewed_fencing_token_followed_by_retry_handling(self) -> None:
		ev1 = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="RFR1")
		ev2 = self._make_opening_event(branch_id=self.branch_1, seq=2, suffix="RFR2")
		self._send_stage1_batch(self.branch_1, [ev1, ev2])

		t0 = datetime(2026, 12, 3, 18, 5, 0)
		clock_val = [t0]

		def _clock() -> datetime:
			return clock_val[0]

		observed_fences: dict[str, int] = {}

		def _spy_process(event_id, **kwargs):
			observed_fences[event_id] = int(kwargs["expected_fence_version"])
			if event_id == ev2["event_id"]:
				raise frappe.QueryDeadlockError(pymysql.OperationalError(1213, "post-renewal deadlock"))
			out = real_process_claimed_stage2_event(event_id, **kwargs)
			clock_val[0] = clock_val[0] + timedelta(seconds=7)
			return out

		policy = Stage2RetryPolicy(max_retries=5, base_delay_seconds=15.0, min_delay_seconds=15.0, max_delay_seconds=60.0, jitter_ratio=0.0)
		with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=_spy_process):
			res = run_stage2_worker_pass(
				worker_id=self._new_worker("T02"),
				batch_size=2,
				lease_ttl_seconds=10,
				renew_threshold_seconds=5.0,
				max_duration_seconds=60.0,
				retry_policy=policy,
				branch_ids=[self.branch_1],
				clock=_clock,
			)

		self.assertEqual(res.completed_count, 1)
		self.assertEqual(res.retried_count, 1)
		self.assertEqual(res.lease_renewals, 1)
		self.assertEqual(observed_fences[ev2["event_id"]], 2)  # Renewed fence token used!

		row2 = frappe.db.get_value(
			"Branch Sync Inbox",
			ev2["event_id"],
			["status", "retry_count", "fence_version", "next_retry_at"],
			as_dict=True,
		)
		self.assertEqual(row2["status"], "STAGE2_RETRY_WAIT")
		self.assertEqual(int(row2["retry_count"]), 1)
		self.assertEqual(int(row2["fence_version"]), 3)  # 0->1 claim, 1->2 renew, 2->3 retry transition
		self.assertEqual(row2["next_retry_at"], t0 + timedelta(seconds=7 + 15))

	def test_03_stale_pre_renewal_token_rejected_across_all_fenced_operations(self) -> None:
		ev = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="STALE_PRE")
		self._send_stage1_batch(self.branch_1, [ev])
		eid = ev["event_id"]

		t0 = datetime(2026, 12, 3, 18, 10, 0)
		w = self._new_worker("T03")
		batch = claim_next_stage2_batch(worker_id=w, batch_size=1, lease_ttl_seconds=10, now=t0, branch_ids=[self.branch_1])
		self.assertIsNotNone(batch)
		pre_renewal_fence = batch.events[0].fence_version  # 1

		try:
			renew_res = renew_stage2_batch_lease(
				worker_id=w,
				claim_token=batch.claim_token,
				event_fences={eid: pre_renewal_fence},
				lease_ttl_seconds=20,
				now=t0 + timedelta(seconds=6),
			)
			renewed_fence = renew_res.renewed_fences[eid]  # 2
			self.assertEqual(renewed_fence, pre_renewal_fence + 1)

			t_use = t0 + timedelta(seconds=7)

			# 1. Obsolete pre-renewal fence rejected by process_claimed_stage2_event()
			with self.assertRaises(FencingLostError):
				real_process_claimed_stage2_event(
					eid, worker_id=w, claim_token=batch.claim_token, expected_fence_version=pre_renewal_fence, now=t_use
				)
			# 2. Obsolete pre-renewal fence rejected by retry AND permanent failure handlers
			self.assertEqual(
				handle_claimed_stage2_event_failure(
					eid, frappe.QueryDeadlockError("old"),
					worker_id=w, claim_token=batch.claim_token, expected_fence_version=pre_renewal_fence, now=t_use,
				).outcome,
				"FENCING_LOST",
			)
			self.assertEqual(
				handle_claimed_stage2_event_failure(
					eid, Stage2PermanentError("BAD", "old"),
					worker_id=w, claim_token=batch.claim_token, expected_fence_version=pre_renewal_fence, now=t_use,
				).outcome,
				"FENCING_LOST",
			)
			# 3. Obsolete pre-renewal fence rejected by renew_stage2_batch_lease() & release_unprocessed_stage2_events()
			with self.assertRaises(FencingLostError):
				renew_stage2_batch_lease(
					worker_id=w, claim_token=batch.claim_token, event_fences={eid: pre_renewal_fence}, lease_ttl_seconds=20, now=t_use
				)
			self.assertEqual(
				release_unprocessed_stage2_events(
					worker_id=w, claim_token=batch.claim_token, event_fences={eid: pre_renewal_fence}, now=t_use
				),
				0,
			)
			# Zero docs, zero anchors, zero L10 tasks created by stale attempts!
			self.assertFalse(frappe.db.exists("POS Opening Entry", ev["source_docname"]))
			self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid, "fence_version")), renewed_fence)

			# 4. Valid renewed fence succeeds cleanly!
			ok_res = real_process_claimed_stage2_event(
				eid, worker_id=w, claim_token=batch.claim_token, expected_fence_version=renewed_fence, now=t_use
			)
			self.assertEqual(ok_res.outcome, "COMPLETED")
			self.assertEqual(ok_res.new_fence_version, renewed_fence + 1)
		finally:
			release_stage2_worker_lease(w, batch.claim_token)

	def test_04_renewal_race_with_recovery_and_competing_worker_ownership(self) -> None:
		# Subcase A: Competing worker reclaims ev2 while original worker attempts inter-event renewal
		ev1 = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="RACE1")
		ev2 = self._make_opening_event(branch_id=self.branch_1, seq=2, suffix="RACE2")
		self._send_stage1_batch(self.branch_1, [ev1, ev2])

		t0 = datetime(2026, 12, 3, 18, 15, 0)
		clock_val = [t0]
		w1 = self._new_worker("T04_W1")
		w2 = self._new_worker("T04_W2")
		w2_batch_holder = [None]

		def _clock() -> datetime:
			return clock_val[0]

		def _w1_process(event_id, **kwargs):
			out = real_process_claimed_stage2_event(event_id, **kwargs)
			if event_id == ev1["event_id"]:
				# Advance clock to t0+7s (within w1's local view, triggers renewal before ev2),
				# BUT meanwhile ev2's lease expires externally and competing worker w2 recovers & claims ev2!
				clock_val[0] = t0 + timedelta(seconds=7)
				frappe.db.sql(
					"UPDATE `tabBranch Sync Inbox` SET `lease_expires_at` = %s WHERE `name` = %s",
					(t0 + timedelta(seconds=5), ev2["event_id"]),
				)
				frappe.db.commit()
				recover_expired_stage2_inbox_leases(now=t0 + timedelta(seconds=6), branch_ids=[self.branch_1])
				w2_batch_holder[0] = claim_next_stage2_batch(
					worker_id=w2, batch_size=1, lease_ttl_seconds=300, now=t0 + timedelta(seconds=6), branch_ids=[self.branch_1]
				)
			return out

		with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=_w1_process):
			res_w1 = run_stage2_worker_pass(
				worker_id=w1,
				batch_size=2,
				lease_ttl_seconds=10,
				renew_threshold_seconds=5.0,
				max_duration_seconds=60.0,
				branch_ids=[self.branch_1],
				clock=_clock,
			)

		self.assertEqual(res_w1.completed_count, 1)
		self.assertEqual(res_w1.lease_renewals, 0)
		self.assertTrue(res_w1.aborted_due_to_lease_loss)
		self.assertTrue(res_w1.worker_lease_released)

		# Competing worker w2 STILL owns ev2 untouched, and completes it with zero duplicates!
		b2 = w2_batch_holder[0]
		self.assertIsNotNone(b2)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev2["event_id"], "locked_by"), w2)
		try:
			r2 = real_process_claimed_stage2_event(
				ev2["event_id"],
				worker_id=w2,
				claim_token=b2.claim_token,
				expected_fence_version=b2.events[0].fence_version,
				now=t0 + timedelta(seconds=8),
			)
			self.assertEqual(r2.outcome, "COMPLETED")
		finally:
			release_stage2_worker_lease(w2, b2.claim_token)
		self.assertEqual(frappe.db.count("POS Opening Entry", {"name": ev2["source_docname"]}), 1)

		# Subcase B: Real two-thread MariaDB race between renew_stage2_batch_lease() and recover_expired_stage2_inbox_leases()
		ev3 = self._make_opening_event(branch_id=self.branch_1, seq=3, suffix="RACE3")
		self._send_stage1_batch(self.branch_1, [ev3])
		w3 = self._new_worker("T04_W3")
		t_r = datetime(2026, 12, 3, 18, 20, 0)
		b3 = claim_next_stage2_batch(worker_id=w3, batch_size=1, lease_ttl_seconds=10, now=t_r, branch_ids=[self.branch_1])
		self.assertIsNotNone(b3)

		sites_path = os.path.abspath(frappe.local.sites_path)
		site_name = frappe.local.site
		barrier = threading.Barrier(2)
		outcomes: dict[str, object] = {}

		def _renew_thread() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				frappe.set_user("Administrator")
				barrier.wait(timeout=10)
				renew_stage2_batch_lease(
					worker_id=w3,
					claim_token=b3.claim_token,
					event_fences={ev3["event_id"]: b3.events[0].fence_version},
					lease_ttl_seconds=30,
					now=t_r + timedelta(seconds=9),
				)
				outcomes["renew"] = "RENEWED"
			except FencingLostError:
				outcomes["renew"] = "FENCING_LOST"
			except Exception as exc:
				outcomes["renew"] = f"ERR:{exc}"
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _recover_thread() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				frappe.set_user("Administrator")
				barrier.wait(timeout=10)
				rec = recover_expired_stage2_inbox_leases(now=t_r + timedelta(seconds=11), branch_ids=[self.branch_1])
				outcomes["recover"] = len(rec)
			except Exception as exc:
				outcomes["recover"] = f"ERR:{exc}"
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t1_th = threading.Thread(target=_renew_thread)
		t2_th = threading.Thread(target=_recover_thread)
		t1_th.start()
		t2_th.start()
		t1_th.join(timeout=30)
		t2_th.join(timeout=30)
		release_stage2_worker_lease(w3, b3.claim_token)

		# Strictly mutually exclusive serialization: either renewal won (recover=0) OR recovery won (renew=FENCING_LOST)!
		self.assertIn(outcomes["renew"], ("RENEWED", "FENCING_LOST"))
		if outcomes["renew"] == "RENEWED":
			self.assertEqual(outcomes["recover"], 0)
		else:
			self.assertEqual(outcomes["recover"], 1)

	# ------------------------------------------------------------------
	# Critical Verification B — Full Stage 1 -> Stage 2 Lifecycle (Tests 5–7)
	# ------------------------------------------------------------------
	def test_05_stage1_to_stage2_complete_pos_graph_lifecycle(self) -> None:
		ev_open = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="FULL")
		ev_orig = self._make_invoice_event(
			branch_id=self.branch_1, seq=2, suffix="ORIG", opening_name=ev_open["source_docname"]
		)
		ev_rep = self._make_invoice_event(
			branch_id=self.branch_1, seq=3, suffix="REP", opening_name=ev_open["source_docname"]
		)
		ev_ret = self._make_invoice_event(
			branch_id=self.branch_1, seq=4, suffix="RET",
			opening_name=ev_open["source_docname"], is_return=1, return_against=ev_orig["source_docname"],
		)
		ev_exch = self._make_exchange_event(
			branch_id=self.branch_1, seq=5, suffix="EX",
			original_invoice=ev_orig["source_docname"],
			return_invoice=ev_ret["source_docname"],
			replacement_invoice=ev_rep["source_docname"],
		)
		ev_close = self._make_closing_event(
			branch_id=self.branch_1, seq=6, suffix="CL",
			opening_name=ev_open["source_docname"],
			invoice_names=[ev_orig["source_docname"], ev_rep["source_docname"]],
		)

		si_before = frappe.db.count("Sales Invoice")
		gle_before = frappe.db.count("GL Entry")
		sle_before = frappe.db.count("Stock Ledger Entry")

		# Stage 1 gzipped HMAC-authenticated reception (persists Inbox + L8 deps, ZERO ERPNext docs!)
		code, resp = self._send_stage1_batch(
			self.branch_1,
			[ev_open, ev_orig, ev_rep, ev_ret, ev_exch, ev_close],
			gzip_body=True,
		)
		self.assertEqual((code, resp["status"]), (200, "OK"))
		self.assertEqual(resp["summary"]["accepted"], 6)
		self.assertFalse(frappe.db.exists("POS Opening Entry", ev_open["source_docname"]))
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_open["event_id"], "unmet_stage2_deps")), 0)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_orig["event_id"], "unmet_stage2_deps")), 1)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_ret["event_id"], "unmet_stage2_deps")), 2)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_ret["event_id"], "unmet_stage3_deps")), 1)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_exch["event_id"], "unmet_stage2_deps")), 3)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_close["event_id"], "unmet_stage2_deps")), 3)

		t0 = datetime(2026, 12, 3, 18, 30, 0)

		# Pass 1: Opening -> PROCESSED; recompute unblocks Orig & Rep
		p1 = run_stage2_worker_pass(worker_id=self._new_worker("T05_P1"), branch_ids=[self.branch_1], now=t0)
		self.assertEqual((p1.claimed_count, p1.completed_count), (1, 1))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_open["event_id"], "status"), "PROCESSED")
		self.assertEqual(frappe.db.get_value("POS Opening Entry", ev_open["source_docname"], "docstatus"), 1)

		# Pass 2: Orig & Rep -> STAGE2_DONE; recompute unblocks Ret
		p2 = run_stage2_worker_pass(worker_id=self._new_worker("T05_P2"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=1))
		self.assertEqual((p2.claimed_count, p2.completed_count), (2, 2))
		for inv_ev in (ev_orig, ev_rep):
			row = frappe.db.get_value(
				"Branch Sync Inbox", inv_ev["event_id"], ["status", "warehouses_verified", "stage3_group_key"], as_dict=True
			)
			self.assertEqual(row["status"], "STAGE2_DONE")
			self.assertEqual(int(row["warehouses_verified"]), 1)
			self.assertEqual(row["stage3_group_key"], f"S3::WH::{WAREHOUSE_A}")

		# Pass 3: Ret -> STAGE2_DONE (keeps unmet_stage3_deps=1 for Stage 3!); recompute unblocks Exchange
		p3 = run_stage2_worker_pass(worker_id=self._new_worker("T05_P3"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=2))
		self.assertEqual((p3.claimed_count, p3.completed_count), (1, 1))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_ret["event_id"], "status"), "STAGE2_DONE")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_ret["event_id"], "unmet_stage3_deps")), 1)

		# Pass 4: Exchange -> PROCESSED
		p4 = run_stage2_worker_pass(worker_id=self._new_worker("T05_P4"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=3))
		self.assertEqual((p4.claimed_count, p4.completed_count), (1, 1))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_exch["event_id"], "status"), "PROCESSED")
		self.assertEqual(frappe.db.get_value("POS Exchange", ev_exch["source_docname"], "docstatus"), 1)

		# Pass 5: Closing Entry stays cleanly deferred awaiting Stage 3 PROCESSED on invoices!
		p5 = run_stage2_worker_pass(worker_id=self._new_worker("T05_P5"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=4))
		self.assertEqual(p5.claimed_count, 0)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_close["event_id"], "status"), "RECEIVED")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_close["event_id"], "unmet_stage2_deps")), 2)
		self.assertFalse(frappe.db.exists("POS Closing Entry", ev_close["source_docname"]))

		# Stage 2 performed ZERO consolidation / GL / SLE!
		self.assertEqual(frappe.db.count("Sales Invoice"), si_before)
		self.assertEqual(frappe.db.count("GL Entry"), gle_before)
		self.assertEqual(frappe.db.count("Stock Ledger Entry"), sle_before)

	def test_06_stage1_to_stage2_mixed_batch_independent_dependent_retryable_and_permanent(self) -> None:
		ev_open_ok = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="MIX_OK")
		ev_open_retry = self._make_opening_event(branch_id=self.branch_1, seq=2, suffix="MIX_RET")
		ev_inv_ok = self._make_invoice_event(
			branch_id=self.branch_1, seq=3, suffix="MIX_INVOK", opening_name=ev_open_ok["source_docname"]
		)
		ev_inv_bad = self._make_invoice_event(
			branch_id=self.branch_1, seq=4, suffix="MIX_INVBAD", opening_name=ev_open_ok["source_docname"],
			items=[
				{"item_code": self.item_a, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_A},
				{"item_code": self.item_b, "qty": 1, "rate": 100.0, "warehouse": WAREHOUSE_B},
			],
		)
		ev_close_blocked = self._make_closing_event(
			branch_id=self.branch_1, seq=5, suffix="MIX_CL",
			opening_name=ev_open_ok["source_docname"],
			invoice_names=[ev_inv_bad["source_docname"]],
		)

		code, resp = self._send_stage1_batch(
			self.branch_1, [ev_open_ok, ev_open_retry, ev_inv_ok, ev_inv_bad, ev_close_blocked]
		)
		self.assertEqual((code, resp["status"]), (200, "OK"))

		t0 = datetime(2026, 12, 3, 18, 40, 0)
		policy = Stage2RetryPolicy(max_retries=5, base_delay_seconds=20.0, min_delay_seconds=20.0, max_delay_seconds=60.0, jitter_ratio=0.0)

		# Pass 1: ev_open_ok succeeds while ev_open_retry hits transient deadlock in same batch!
		def _fail_retry_once(event_id, **kwargs):
			if event_id == ev_open_retry["event_id"]:
				raise frappe.QueryDeadlockError(pymysql.OperationalError(1213, "transient"))
			return real_process_claimed_stage2_event(event_id, **kwargs)

		with patch("jk_sync.sync.stage2_worker.process_claimed_stage2_event", side_effect=_fail_retry_once):
			p1 = run_stage2_worker_pass(worker_id=self._new_worker("T06_P1"), retry_policy=policy, branch_ids=[self.branch_1], now=t0)

		self.assertEqual((p1.completed_count, p1.retried_count), (1, 1))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_open_ok["event_id"], "status"), "PROCESSED")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_open_retry["event_id"], "status"), "STAGE2_RETRY_WAIT")

		# Pass 2 (before ev_open_retry's next_retry_at): ev_inv_ok completes AND ev_inv_bad goes DEAD_LETTER + blocks ev_close_blocked!
		p2 = run_stage2_worker_pass(
			worker_id=self._new_worker("T06_P2"),
			retry_policy=policy,
			branch_ids=[self.branch_1],
			now=t0 + timedelta(seconds=5),
		)
		self.assertEqual((p2.completed_count, p2.dead_lettered_count), (1, 1))
		self.assertEqual(p2.dlq_propagation_transitioned_count, 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_inv_ok["event_id"], "status"), "STAGE2_DONE")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_inv_bad["event_id"], "status"), "DEAD_LETTER")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_close_blocked["event_id"], "status"), "BLOCKED_BY_DEPENDENCY")
		# ev_open_retry was NOT reclaimed early!
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_open_retry["event_id"], "status"), "STAGE2_RETRY_WAIT")

		# Pass 3 (after ev_open_retry's next_retry_at): ev_open_retry succeeds cleanly & clears retry metadata!
		p3 = run_stage2_worker_pass(
			worker_id=self._new_worker("T06_P3"),
			retry_policy=policy,
			branch_ids=[self.branch_1],
			now=t0 + timedelta(seconds=21),
		)
		self.assertEqual(p3.completed_count, 1)
		ret_row = frappe.db.get_value(
			"Branch Sync Inbox", ev_open_retry["event_id"], ["status", "retry_count", "next_retry_at", "failed_stage"], as_dict=True
		)
		self.assertEqual(ret_row["status"], "PROCESSED")
		self.assertEqual(int(ret_row["retry_count"]), 1)
		self.assertIsNone(ret_row["next_retry_at"])
		self.assertIsNone(ret_row["failed_stage"])

	def test_07_duplicate_batch_delivery_and_concurrent_stage1_receipt_no_duplicates(self) -> None:
		ev1 = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="DUP1")
		ev2 = self._make_invoice_event(branch_id=self.branch_1, seq=2, suffix="DUP2", opening_name=ev1["source_docname"])

		# 1st delivery: ACCEPTED
		code1, resp1 = self._send_stage1_batch(self.branch_1, [ev1, ev2])
		self.assertEqual((code1, resp1["summary"]["accepted"]), (200, 2))
		# 2nd delivery (before Stage 2): DUPLICATE_ACK
		code2, resp2 = self._send_stage1_batch(self.branch_1, [ev1, ev2])
		self.assertEqual((code2, resp2["summary"]["duplicate"], resp2["summary"]["accepted"]), (200, 2, 0))

		# Process through Stage 2
		t0 = datetime(2026, 12, 3, 18, 50, 0)
		p1 = run_stage2_worker_pass(worker_id=self._new_worker("T07_P1"), branch_ids=[self.branch_1], now=t0)
		p2 = run_stage2_worker_pass(worker_id=self._new_worker("T07_P2"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=1))
		self.assertEqual((p1.completed_count, p2.completed_count), (1, 1))

		# 3rd delivery (after Stage 2): DUPLICATE_ACK reporting current PROCESSED/STAGE2_DONE, zero re-processing!
		code3, resp3 = self._send_stage1_batch(self.branch_1, [ev1, ev2])
		self.assertEqual((code3, resp3["summary"]["duplicate"]), (200, 2))
		self.assertEqual(resp3["results"][0]["inbox_status"], "PROCESSED")
		self.assertEqual(resp3["results"][1]["inbox_status"], "STAGE2_DONE")

		p3 = run_stage2_worker_pass(worker_id=self._new_worker("T07_P3"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=2))
		self.assertEqual(p3.claimed_count, 0)
		self.assertEqual(frappe.db.count("POS Opening Entry", {"name": ev1["source_docname"]}), 1)
		self.assertEqual(frappe.db.count("POS Invoice", {"name": ev2["source_docname"]}), 1)

		# Subcase B: Concurrent Stage 1 batch receipt on 2 real MariaDB threads -> 1 ACCEPTED, 1 DUPLICATE_ACK, 1 ERPNext doc!
		ev_conc = self._make_opening_event(branch_id=self.branch_2, seq=1, suffix="CONC_S1")
		sites_path = os.path.abspath(frappe.local.sites_path)
		site_name = frappe.local.site
		barrier = threading.Barrier(2)
		s1_outcomes: list[dict] = [{}, {}]
		s1_errors: list[Exception] = []

		def _ingest_thread(idx: int) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				frappe.set_user("Administrator")
				barrier.wait(timeout=10)
				s1_outcomes[idx] = ingest_sync_batch(self.branch_2, {"branch_id": self.branch_2, "events": [ev_conc]})
			except Exception as exc:
				s1_errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		threads = [threading.Thread(target=_ingest_thread, args=(i,)) for i in range(2)]
		for th in threads:
			th.start()
		for th in threads:
			th.join(timeout=30)

		self.assertEqual(s1_errors, [])
		statuses = sorted(o["results"][0]["status"] for o in s1_outcomes)
		self.assertEqual(statuses, ["ACCEPTED", "DUPLICATE_ACK"])

		p_b2 = run_stage2_worker_pass(worker_id=self._new_worker("T07_B2"), branch_ids=[self.branch_2], now=t0 + timedelta(seconds=3))
		self.assertEqual(p_b2.completed_count, 1)
		self.assertEqual(frappe.db.count("POS Opening Entry", {"name": ev_conc["source_docname"]}), 1)

	# ------------------------------------------------------------------
	# Critical Verification C — Dependency + Retry + DLQ Interaction (Test 8)
	# ------------------------------------------------------------------
	def test_08_dependency_retry_and_dlq_interaction_no_double_count_or_duplicate_l10(self) -> None:
		# Part A: Out-of-order invoice arrives first (missing opening) -> stays deferred via Step 3, 0 retries, 0 poisoned anchors
		ev_open = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="DEP_O")
		ev_inv = self._make_invoice_event(branch_id=self.branch_1, seq=2, suffix="DEP_I", opening_name=ev_open["source_docname"])

		# Deliver invoice first, force unmet_stage2_deps=0 to exercise Step 4 -> Step 3 runtime deferral path
		self._send_stage1_batch(self.branch_1, [ev_inv])
		frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `event_id` = %s", (ev_inv["event_id"],))
		frappe.db.sql("UPDATE `tabBranch Sync Inbox` SET `unmet_stage2_deps` = 0 WHERE `name` = %s", (ev_inv["event_id"],))
		frappe.db.commit()

		t0 = datetime(2026, 12, 3, 19, 0, 0)
		p1 = run_stage2_worker_pass(worker_id=self._new_worker("T08_1"), branch_ids=[self.branch_1], now=t0)
		self.assertEqual((p1.deferred_count, p1.retried_count, p1.dead_lettered_count), (1, 0, 0))
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_inv["event_id"], "retry_count")), 0)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_inv["event_id"], "unmet_stage2_deps")), 1)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` LIKE %s", (f"%{self._run_tag}%",))[0][0],
			0,
		)

		# Now deliver a PERMANENTLY failing ev_open (disabled/non-existent POS profile) -> DEAD_LETTER + L7 + L10 blocks ev_inv!
		ev_open_bad = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="DEP_O")
		ev_open_bad["payload"]["doc"]["pos_profile"] = "NON_EXISTENT_PROFILE_S6"
		self._send_stage1_batch(self.branch_1, [ev_open_bad])

		p2 = run_stage2_worker_pass(worker_id=self._new_worker("T08_2"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=1))
		self.assertEqual(p2.dead_lettered_count, 1)
		self.assertEqual(p2.dlq_propagation_transitioned_count, 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_open_bad["event_id"], "status"), "DEAD_LETTER")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_inv["event_id"], "status"), "BLOCKED_BY_DEPENDENCY")

		# Stage 1 arrival of a LATER downstream event referencing ev_inv (whose anchor is blocked_by_upstream=1)
		# is IMMEDIATELY persisted as BLOCKED_BY_DEPENDENCY!
		ev_close_late = self._make_closing_event(
			branch_id=self.branch_1, seq=3, suffix="DEP_LATE",
			opening_name=ev_open_bad["source_docname"],
			invoice_names=[ev_inv["source_docname"]],
		)
		code_l, resp_l = self._send_stage1_batch(self.branch_1, [ev_close_late])
		self.assertEqual(code_l, 200)
		self.assertEqual(resp_l["results"][0]["inbox_status"], "BLOCKED_BY_DEPENDENCY")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_close_late["event_id"], "status"), "BLOCKED_BY_DEPENDENCY")

		# Zero duplicate PENDING L10 propagation tasks!
		pending_l10 = frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` LIKE %s AND `status` = 'PENDING'",
			(f"%{self._run_tag}%",),
		)[0][0]
		self.assertEqual(pending_l10, 0)

	# ------------------------------------------------------------------
	# Multi-branch Fairness & Real 2-Worker Concurrency after Stage 1 (Test 9)
	# ------------------------------------------------------------------
	def test_09_multi_branch_fairness_and_concurrent_stage2_workers_after_stage1(self) -> None:
		# Branch 1 gets 5 events; Branch 2 gets 2; Branch 3 gets 2
		b1_evs = [self._make_opening_event(branch_id=self.branch_1, seq=i, suffix=f"F1_{i}") for i in range(1, 6)]
		b2_evs = [self._make_opening_event(branch_id=self.branch_2, seq=i, suffix=f"F2_{i}") for i in range(1, 3)]
		b3_evs = [self._make_opening_event(branch_id=self.branch_3, seq=i, suffix=f"F3_{i}") for i in range(1, 3)]

		self.assertEqual(self._send_stage1_batch(self.branch_1, b1_evs)[0], 200)
		self.assertEqual(self._send_stage1_batch(self.branch_2, b2_evs)[0], 200)
		self.assertEqual(self._send_stage1_batch(self.branch_3, b3_evs)[0], 200)

		all_branches = [self.branch_1, self.branch_2, self.branch_3]
		t0 = datetime(2026, 12, 3, 19, 10, 0)

		# First 3 single-event passes MUST serve all 3 distinct branches (fair LRD round-robin!)
		served_branches = []
		for i in range(3):
			r = run_stage2_worker_pass(
				worker_id=self._new_worker(f"T09_FAIR_{i}"),
				batch_size=1,
				allow_overflow=False,
				branch_ids=all_branches,
				now=t0 + timedelta(seconds=i),
			)
			self.assertEqual(r.completed_count, 1)
			served_branches.append(r.branch_id)
		self.assertEqual(set(served_branches), set(all_branches))

		# Now launch 2 real concurrent Stage 2 workers draining the remaining 6 events across all 3 branches!
		sites_path = os.path.abspath(frappe.local.sites_path)
		site_name = frappe.local.site
		w_ids = [self._new_worker("T09_C0"), self._new_worker("T09_C1")]
		barrier = threading.Barrier(2)
		completed_by_thread: list[list[str]] = [[], []]
		errors: list[Exception] = []

		def _worker(idx: int) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				frappe.set_user("Administrator")
				barrier.wait(timeout=15)
				for _ in range(6):
					res = run_stage2_worker_pass(
						worker_id=w_ids[idx],
						batch_size=2,
						branch_ids=all_branches,
						allow_overflow=True,
					)
					completed_by_thread[idx].extend(e.event_id for e in res.events if e.outcome == "COMPLETED")
					if res.claimed_count == 0:
						break
			except Exception as exc:
				errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		threads = [threading.Thread(target=_worker, args=(i,)) for i in range(2)]
		for th in threads:
			th.start()
		for th in threads:
			th.join(timeout=60)

		self.assertEqual(errors, [], f"Concurrent workers raised: {errors}")
		s0, s1 = set(completed_by_thread[0]), set(completed_by_thread[1])
		self.assertEqual(s0 & s1, set())
		self.assertEqual(len(completed_by_thread[0]) + len(completed_by_thread[1]), 6)

		frappe.db.rollback()
		for ev in b1_evs + b2_evs + b3_evs:
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev["event_id"], "status"), "PROCESSED")
			self.assertEqual(frappe.db.count("POS Opening Entry", {"name": ev["source_docname"]}), 1)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` IN %s", (tuple(all_branches),))[0][0],
			0,
		)

	# ------------------------------------------------------------------
	# Worker Crash, Expired-Lease Recovery & Exhaustion -> DLQ Propagation (Test 10)
	# ------------------------------------------------------------------
	def test_10_worker_crash_recovery_and_retry_exhaustion_end_to_end(self) -> None:
		ev_open = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="CRASH_O")
		ev_inv = self._make_invoice_event(branch_id=self.branch_1, seq=2, suffix="CRASH_I", opening_name=ev_open["source_docname"])
		self._send_stage1_batch(self.branch_1, [ev_open, ev_inv])

		t = datetime(2026, 12, 3, 19, 20, 0)
		# Simulate 3 consecutive crashed workers whose leases expire (max_retries=3)
		for crash_idx in (1, 2, 3):
			w = self._new_worker(f"T10_CRASH_{crash_idx}")
			b = claim_next_stage2_batch(worker_id=w, batch_size=1, lease_ttl_seconds=10, now=t, branch_ids=[self.branch_1])
			self.assertIsNotNone(b)
			self.assertEqual(b.events[0].event_id, ev_open["event_id"])
			# Worker crashes without releasing L4 lease or completing!
			t_exp = t + timedelta(seconds=15)
			purge_expired_stage2_worker_leases(now=t_exp)
			rec = recover_expired_stage2_inbox_leases(now=t_exp, max_retries=3, branch_ids=[self.branch_1])
			self.assertEqual(len(rec), 1)
			if crash_idx < 3:
				self.assertEqual(rec[0]["new_status"], "STAGE2_RETRY_WAIT")
				self.assertFalse(rec[0]["dlq_propagation_enqueued"])
			else:
				self.assertEqual(rec[0]["new_status"], "DEAD_LETTER")
				self.assertTrue(rec[0]["dlq_propagation_enqueued"])
			t = t_exp + timedelta(seconds=1)

		# Downstream propagation blocks ev_inv cleanly!
		prop_res = process_dlq_propagation_batch(worker_id=self._new_worker("T10_PROP"), now=t)
		self.assertIn(ev_inv["event_id"], prop_res.transitioned_events)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_open["event_id"], "status"), "DEAD_LETTER")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_inv["event_id"], "status"), "BLOCKED_BY_DEPENDENCY")

	# ------------------------------------------------------------------
	# Atomic Rollback & Lease Expiry During Processing (Test 11)
	# ------------------------------------------------------------------
	def test_11_atomic_rollback_and_lease_expiry_during_processing_after_stage1(self) -> None:
		ev_open = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="RB_O")
		ev_inv = self._make_invoice_event(branch_id=self.branch_1, seq=2, suffix="RB_I", opening_name=ev_open["source_docname"])
		self._send_stage1_batch(self.branch_1, [ev_open, ev_inv])

		t0 = datetime(2026, 12, 3, 19, 30, 0)
		# Subcase A: Lease expires mid-execution on ev_open -> FencingLostError rolls back doc + anchor!
		clock_val = [t0]

		def _clock() -> datetime:
			return clock_val[0]

		def _outlive_opening(parsed):
			out = real_execute_doctype_handler_in_tx(parsed)
			clock_val[0] = t0 + timedelta(seconds=15)
			return out

		with patch("jk_sync.sync.stage2_processor._execute_doctype_handler_in_tx", side_effect=_outlive_opening):
			r_exp = run_stage2_worker_pass(
				worker_id=self._new_worker("T11_EXP"),
				batch_size=1,
				lease_ttl_seconds=10,
				max_duration_seconds=60.0,
				branch_ids=[self.branch_1],
				clock=_clock,
			)
		self.assertEqual(r_exp.fencing_lost_count, 1)
		self.assertTrue(r_exp.worker_lease_released)
		self.assertFalse(frappe.db.exists("POS Opening Entry", ev_open["source_docname"]))

		# Recover & complete ev_open cleanly
		recover_expired_stage2_inbox_leases(now=t0 + timedelta(seconds=20), branch_ids=[self.branch_1])
		r_open = run_stage2_worker_pass(worker_id=self._new_worker("T11_OK"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=21))
		self.assertEqual(r_open.completed_count, 1)

		# Subcase B: Post-submit failure inside satisfy_anchor_in_tx on ev_inv -> rolls back POS Invoice + anchor atomically!
		with patch("jk_sync.sync.dependencies.satisfy_anchor_in_tx", side_effect=RuntimeError("post-submit anchor crash")):
			r_rb = run_stage2_worker_pass(worker_id=self._new_worker("T11_RB"), branch_ids=[self.branch_1], now=t0 + timedelta(seconds=22))
		self.assertEqual((r_rb.retried_count, r_rb.unexpected_error_count), (1, 1))
		self.assertTrue(r_rb.worker_lease_released)
		self.assertFalse(frappe.db.exists("POS Invoice", ev_inv["source_docname"]))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_inv["event_id"], "status"), "STAGE2_RETRY_WAIT")
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Invoice", ev_inv["source_docname"]),))[0][0],
			0,
		)

	# ------------------------------------------------------------------
	# Bounded Pass, Empty Batch & Lease Cleanup (Test 12)
	# ------------------------------------------------------------------
	def test_12_bounded_pass_empty_batch_and_lease_cleanup(self) -> None:
		# Empty batch exits cleanly with zero leases
		w_empty = self._new_worker("T12_EMPTY")
		r_empty = run_stage2_worker_pass(worker_id=w_empty, branch_ids=[self.branch_1])
		self.assertEqual((r_empty.claimed_count, r_empty.worker_lease_released), (0, True))

		evs = [self._make_opening_event(branch_id=self.branch_1, seq=i, suffix=f"BND_{i}") for i in range(1, 5)]
		self._send_stage1_batch(self.branch_1, evs)

		t0 = datetime(2026, 12, 3, 19, 40, 0)
		w_bnd = self._new_worker("T12_BND")
		r_bnd = run_stage2_worker_pass(worker_id=w_bnd, batch_size=2, branch_ids=[self.branch_1], now=t0)
		self.assertEqual((r_bnd.claimed_count, r_bnd.completed_count, r_bnd.worker_lease_released), (2, 2, True))
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` = %s", (w_bnd,))[0][0],
			0,
		)

	# ------------------------------------------------------------------
	# Section 5 — RQ Job Adapter Feature-Flag Gate & Timeout Invariants (Test 13)
	# ------------------------------------------------------------------
	def test_13_rq_adapter_feature_flag_gate_and_timeout_hierarchy(self) -> None:
		ev = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="RQ_GATE")
		self._send_stage1_batch(self.branch_1, [ev])

		# Default require_enabled=True skips safely on development.localhost (is_cloud=0, sync_v2_enabled=0)
		skipped = execute_stage2_worker_job(branch_ids=[self.branch_1])
		self.assertTrue(skipped["skipped"])
		self.assertEqual(skipped["reason"], "SYNC_V2_DISABLED_OR_NOT_CLOUD")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev["event_id"], "status"), "RECEIVED")

		self.assertIsNone(enqueue_stage2_worker_pass(branch_ids=[self.branch_1]))

		# Timeout >= lease_ttl rejected to preserve Phase 1B timeout hierarchy!
		with self.assertRaises(ValueError):
			enqueue_stage2_worker_pass(timeout=300, lease_ttl_seconds=300, require_enabled=False)

		# Verified frappe.enqueue call signature when enabled
		with patch("jk_sync.sync.stage2_worker.frappe.enqueue", return_value="MOCK_JOB") as mock_enq:
			job_ref = enqueue_stage2_worker_pass(
				queue="default",
				timeout=STAGE2_TIMEOUTS.rq_job_timeout,
				enqueue_after_commit=True,
				require_enabled=False,
				branch_ids=[self.branch_1],
			)
		self.assertEqual(job_ref, "MOCK_JOB")
		mock_enq.assert_called_once()
		call_args, call_kwargs = mock_enq.call_args
		self.assertEqual(call_args[0], STAGE2_RQ_JOB_METHOD)
		self.assertEqual(call_kwargs["queue"], "default")
		self.assertEqual(call_kwargs["timeout"], 180)
		self.assertTrue(call_kwargs["enqueue_after_commit"])

	# ------------------------------------------------------------------
	# Section 5 — Genuine Isolated Redis RQ Round-Trip (Stage 1 -> RQ -> Stage 2) (Test 14)
	# ------------------------------------------------------------------
	def test_14_real_isolated_redis_rq_roundtrip_stage1_to_stage2(self) -> None:
		ev = self._make_opening_event(branch_id=self.branch_1, seq=1, suffix="RQ_REAL")
		code, resp = self._send_stage1_batch(self.branch_1, [ev])
		self.assertEqual((code, resp["status"]), (200, "OK"))

		isolated_q_short = f"jk_sync_s2_test_{self._run_tag.lower()}"
		isolated_q_full = generate_qname(isolated_q_short)
		worker_id = self._new_worker("T14_RQ")
		redis_conn = get_redis_conn()
		enqueued_job = None

		try:
			# Allow ONLY our disposable queue in-memory without modifying common_site_config.json
			with patch(
				"frappe.utils.background_jobs.get_queues_timeout",
				return_value={"short": 300, "default": 300, "long": 1500, isolated_q_short: 180},
			):
				enqueued_job = enqueue_stage2_worker_pass(
					queue=isolated_q_short,
					timeout=STAGE2_TIMEOUTS.rq_job_timeout,
					enqueue_after_commit=False,
					require_enabled=False,
					worker_id=worker_id,
					batch_size=5,
					branch_ids=[self.branch_1],
				)
			self.assertIsNotNone(enqueued_job)
			self.assertEqual(enqueued_job.get_status(refresh=True), "queued")

			# Execute genuinely via RQ SimpleWorker(burst=True) in a real OS subprocess so RQ's
			# signal handlers run cleanly on its main thread and frappe.destroy() stays isolated!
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
				timeout=60,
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
			self.assertEqual(ret["completed_count"], 1)
			self.assertTrue(ret["worker_lease_released"])
			# Verify strict JSON-serializability of RQ return payload
			json.dumps(ret)

			# Verify durable MariaDB state committed by the RQ worker
			frappe.db.rollback()
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev["event_id"], "status"), "PROCESSED")
			self.assertEqual(frappe.db.get_value("POS Opening Entry", ev["source_docname"], "docstatus"), 1)
			self.assertEqual(
				frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` = %s", (worker_id,))[0][0],
				0,
			)
		finally:
			# Clean up all disposable Redis keys for our isolated queue/job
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
