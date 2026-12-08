"""Phase 2.2 (Steps 1 & 2) tests: Stage 2 fair branch scheduling, candidate ordering,
atomic L1->L3->L4 claiming, real multi-connection worker concurrency, expired lease recovery,
and stale-worker fencing.

All tests target `development.localhost` exclusively without modifying `Branch Sync Config`
(`is_cloud=0`, `sync_v2_enabled=0`) and clean up all disposable test rows in `tearDown()`.
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from datetime import datetime, timedelta
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

from jk_sync.db.schema import EPOCH_TIMESTAMP
from jk_sync.db.tx import FencingLostError, STAGE2_TIMEOUTS, strict_sync_transaction
from jk_sync.sync.stage2 import (
	_fetch_expired_stage2_lease_page_in_tx,
	_fetch_stage2_candidate_page_in_tx,
	_try_claim_branch_in_strict_tx,
	claim_next_stage2_batch,
	fenced_update_claimed_event_in_tx,
	list_eligible_branches_in_fairness_order,
	lock_and_verify_claimed_event_in_tx,
	make_stage2_worker_id,
	purge_expired_stage2_worker_leases,
	recover_expired_stage2_inbox_leases,
	release_stage2_worker_lease,
	select_stage2_candidates_for_branch,
)
from jk_sync.sync.stage2_worker import renew_stage2_batch_lease


class TestPhase22Stage2FairClaim(FrappeTestCase):
	"""Verification of Stage 2 Steps 1 & 2 on development.localhost."""

	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.db.rollback()

		self._run_tag = uuid.uuid4().hex[:8].upper()
		self._branches: list[str] = []
		self._event_ids: list[str] = []
		self._worker_ids: list[str] = []

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		else:
			frappe.db.rollback()

		if self._worker_ids:
			frappe.db.sql(
				"DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` IN %s",
				(tuple(self._worker_ids),),
			)
		if self._branches:
			frappe.db.sql(
				"DELETE FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` IN %s",
				(tuple(self._branches),),
			)
			frappe.db.sql(
				"DELETE FROM `tabBranch Sync Inbox` WHERE `branch_id` IN %s",
				(tuple(self._branches),),
			)
			frappe.db.sql(
				"DELETE FROM `jk_sync_branch_fairness` WHERE `branch_id` IN %s",
				(tuple(self._branches),),
			)
		if self._event_ids:
			frappe.db.sql(
				"DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s",
				(tuple(self._event_ids),),
			)
		frappe.db.sql(
			"DELETE FROM `jk_sync_dlq_propagation` WHERE `root_docname` LIKE %s",
			(f"P22_{self._run_tag}_%",),
		)
		frappe.db.sql(
			"DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` LIKE %s",
			(f"%P22_{self._run_tag}_%",),
		)

		frappe.db.commit()

		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0)
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0)

	def _register_branch(self, label: str, *, last_dispatched_at: str | datetime = EPOCH_TIMESTAMP) -> str:
		branch_id = f"P22_{self._run_tag}_{label}"
		self._branches.append(branch_id)
		now = frappe.utils.now_datetime()
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_branch_fairness` (`branch_id`, `last_dispatched_at`, `updated_at`)
			VALUES (%s, %s, %s)
			""",
			(branch_id, last_dispatched_at, now),
		)
		return branch_id

	def _new_worker_id(self, label: str) -> str:
		wid = make_stage2_worker_id(f"P22-{self._run_tag}-{label}")
		self._worker_ids.append(wid)
		return wid

	def _insert_inbox_event(
		self,
		*,
		branch_id: str,
		branch_seq_id: int,
		event_type: str = "POS Invoice",
		stage2_priority: int = 20,
		status: str = "RECEIVED",
		unmet_stage2_deps: int = 0,
		next_retry_at: datetime | None = None,
		retry_count: int = 0,
		event_id: str | None = None,
	) -> str:
		eid = event_id or f"P22E-{self._run_tag}-{uuid.uuid4().hex[:10]}"
		self._event_ids.append(eid)
		now = frappe.utils.now_datetime()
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
				%s, %s, %s, %s, %s,
				%s, %s, %s, 'Administrator',
				%s, %s, 0,
				0, %s, %s,
				0, 1, 0, 0,
				%s
			)
			""",
			(
				eid,
				now,
				now,
				eid,
				branch_id,
				branch_seq_id,
				event_type,
				status,
				f"hash-{eid}",
				event_type,
				f"{branch_id}-DOC-{branch_seq_id}",
				stage2_priority,
				unmet_stage2_deps,
				retry_count,
				next_retry_at,
				'{"doc":{"name":"placeholder"}}',
			),
		)
		return eid

	# ------------------------------------------------------------------
	# Test 1: Fair round-robin scheduling across 5 branches
	# ------------------------------------------------------------------
	def test_01_fair_round_robin_across_five_branches(self) -> None:
		branches = [self._register_branch(f"B{i}") for i in range(1, 6)]
		for br in branches:
			self._insert_inbox_event(branch_id=br, branch_seq_id=101)
			self._insert_inbox_event(branch_id=br, branch_seq_id=102)
		frappe.db.commit()

		wid = self._new_worker_id("RR1")
		base_time = datetime(2026, 12, 1, 12, 0, 0)
		claimed_order: list[str] = []

		for step in range(10):
			t = base_time + timedelta(milliseconds=step * 10)
			batch = claim_next_stage2_batch(
				worker_id=wid,
				batch_size=1,
				now=t,
				branch_ids=branches,
			)
			self.assertIsNotNone(batch)
			claimed_order.append(batch.branch_id)
			self.assertEqual(len(batch.events), 1)
			self.assertEqual(release_stage2_worker_lease(batch.worker_id, batch.claim_token), 1)

		# First 5 claims visit all 5 branches once; next 5 claims visit all 5 branches again
		self.assertEqual(claimed_order[:5], branches)
		self.assertEqual(claimed_order[5:], branches)

		# Verify fairness timestamps rotated forward monotonically on all 5 branches
		fair_rows = frappe.db.sql(
			"SELECT branch_id, last_dispatched_at FROM `jk_sync_branch_fairness` WHERE branch_id IN %s",
			(tuple(branches),),
			as_dict=True,
		)
		for row in fair_rows:
			self.assertGreaterEqual(row["last_dispatched_at"], base_time)

		# 11th claim finds no eligible events remaining
		self.assertIsNone(
			claim_next_stage2_batch(worker_id=wid, batch_size=1, now=base_time + timedelta(seconds=1), branch_ids=branches)
		)

	# ------------------------------------------------------------------
	# Test 2: Busy branch does not starve quiet branches
	# ------------------------------------------------------------------
	def test_02_busy_branch_does_not_starve_quiet_branches(self) -> None:
		busy = self._register_branch("00_BUSY")
		quiet = [self._register_branch(f"0{i}_QUIET") for i in range(1, 5)]
		all_branches = [busy] + quiet

		for seq in range(1, 51):
			self._insert_inbox_event(branch_id=busy, branch_seq_id=seq)
		for q in quiet:
			self._insert_inbox_event(branch_id=q, branch_seq_id=1)
		frappe.db.commit()

		# Scenario A: Single worker looping — busy gets slice 1 (5 events), then ALL 4 quiet branches
		# MUST be served before busy receives slice 2!
		wid1 = self._new_worker_id("SINGLE")
		base = datetime(2026, 12, 1, 13, 0, 0)
		served: list[str] = []
		for i in range(6):
			b = claim_next_stage2_batch(
				worker_id=wid1,
				batch_size=5,
				now=base + timedelta(milliseconds=i * 20),
				branch_ids=all_branches,
			)
			self.assertIsNotNone(b)
			served.append(b.branch_id)
			release_stage2_worker_lease(b.worker_id, b.claim_token)

		self.assertEqual(served[0], busy)
		self.assertEqual(served[1:5], quiet)
		self.assertEqual(served[5], busy)

		# Scenario B: While wid1 holds an active lease on busy, a new event arrives on quiet[0] ->
		# wid2 MUST prioritize quiet[0] (active_workers=0) over busy (active_workers=1) even if
		# busy has 40 events waiting!
		self._insert_inbox_event(branch_id=quiet[0], branch_seq_id=2)
		frappe.db.commit()

		b_busy_active = claim_next_stage2_batch(
			worker_id=wid1,
			batch_size=5,
			now=base + timedelta(seconds=1),
			branch_ids=[busy],
		)
		self.assertIsNotNone(b_busy_active)
		self.assertEqual(b_busy_active.branch_id, busy)

		wid2 = self._new_worker_id("SECOND")
		b_quiet_priority = claim_next_stage2_batch(
			worker_id=wid2,
			batch_size=5,
			now=base + timedelta(seconds=1, milliseconds=50),
			branch_ids=all_branches,
		)
		self.assertIsNotNone(b_quiet_priority)
		self.assertEqual(b_quiet_priority.branch_id, quiet[0])
		release_stage2_worker_lease(b_busy_active.worker_id, b_busy_active.claim_token)
		release_stage2_worker_lease(b_quiet_priority.worker_id, b_quiet_priority.claim_token)

	# ------------------------------------------------------------------
	# Test 3: Empty and ineligible branch queues do not block other branches
	# ------------------------------------------------------------------
	def test_03_empty_and_ineligible_branch_queues_do_not_block_other_branches(self) -> None:
		now = datetime(2026, 12, 1, 14, 0, 0)
		b_empty = self._register_branch("1_EMPTY")
		b_dep_blocked = self._register_branch("2_DEP_WAIT")
		b_retry_future = self._register_branch("3_RETRY_FUTURE")
		b_terminal = self._register_branch("4_TERMINAL")
		b_ready = self._register_branch("5_READY")
		all_branches = [b_empty, b_dep_blocked, b_retry_future, b_terminal, b_ready]

		self._insert_inbox_event(branch_id=b_dep_blocked, branch_seq_id=1, unmet_stage2_deps=1)
		self._insert_inbox_event(
			branch_id=b_retry_future,
			branch_seq_id=1,
			status="STAGE2_RETRY_WAIT",
			next_retry_at=now + timedelta(seconds=120),
		)
		self._insert_inbox_event(branch_id=b_terminal, branch_seq_id=1, status="DEAD_LETTER")
		self._insert_inbox_event(branch_id=b_terminal, branch_seq_id=2, status="STAGE2_DONE")
		self._insert_inbox_event(branch_id=b_terminal, branch_seq_id=3, status="PROCESSED")
		ready_eid = self._insert_inbox_event(branch_id=b_ready, branch_seq_id=1, status="RECEIVED")
		frappe.db.commit()

		eligible = list_eligible_branches_in_fairness_order(now=now, branch_ids=all_branches)
		self.assertEqual([r["branch_id"] for r in eligible], [b_ready])

		wid = self._new_worker_id("EMPTYTEST")
		batch = claim_next_stage2_batch(worker_id=wid, batch_size=10, now=now, branch_ids=all_branches)
		self.assertIsNotNone(batch)
		self.assertEqual(batch.branch_id, b_ready)
		self.assertEqual([e.event_id for e in batch.events], [ready_eid])

		# Empty/ineligible branches kept their original epoch fairness watermark untouched
		untouched = frappe.db.sql(
			"SELECT branch_id, last_dispatched_at FROM `jk_sync_branch_fairness` WHERE branch_id IN %s",
			((b_empty, b_dep_blocked, b_retry_future, b_terminal),),
			as_dict=True,
		)
		for row in untouched:
			self.assertEqual(str(row["last_dispatched_at"]), "1970-01-01 00:00:00")

		# Next claim returns None cleanly and writes no new worker lease
		wid_idle = self._new_worker_id("IDLE")
		self.assertIsNone(
			claim_next_stage2_batch(worker_id=wid_idle, batch_size=10, now=now + timedelta(seconds=1), branch_ids=all_branches)
		)
		lease_cnt = frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE worker_id = %s",
			(wid_idle,),
		)[0][0]
		self.assertEqual(lease_cnt, 0)

	# ------------------------------------------------------------------
	# Test 4: Branch-scoped sequence semantics & out-of-order sequences
	# ------------------------------------------------------------------
	def test_04_branch_scoped_sequence_ordering_and_out_of_order_sequences(self) -> None:
		b1 = self._register_branch("SEQ_B1")
		b2 = self._register_branch("SEQ_B2")
		now = datetime(2026, 12, 1, 15, 0, 0)

		# Out-of-order, non-contiguous sequences on b1 with mixed priorities
		e_inv_105 = self._insert_inbox_event(branch_id=b1, branch_seq_id=105, event_type="POS Invoice", stage2_priority=20)
		e_close_103 = self._insert_inbox_event(branch_id=b1, branch_seq_id=103, event_type="POS Closing", stage2_priority=40)
		e_inv_101 = self._insert_inbox_event(branch_id=b1, branch_seq_id=101, event_type="POS Invoice", stage2_priority=20)
		e_open_110 = self._insert_inbox_event(branch_id=b1, branch_seq_id=110, event_type="POS Opening", stage2_priority=10)

		# Lower AND overlapping sequences on b2 must remain isolated to b2
		e_b2_1 = self._insert_inbox_event(branch_id=b2, branch_seq_id=1, event_type="POS Invoice", stage2_priority=20)
		e_b2_101 = self._insert_inbox_event(branch_id=b2, branch_seq_id=101, event_type="POS Invoice", stage2_priority=20)
		frappe.db.commit()

		# Step 1 read-only selection uses Phase 1B ordering
		b1_cands = select_stage2_candidates_for_branch(b1, now=now, limit=10)
		self.assertEqual([c["event_id"] for c in b1_cands], [e_open_110, e_inv_101, e_inv_105, e_close_103])

		b2_cands = select_stage2_candidates_for_branch(b2, now=now, limit=10)
		self.assertEqual([c["event_id"] for c in b2_cands], [e_b2_1, e_b2_101])

		# Claim respects exact per-branch priority + branch_seq_id ordering
		wid = self._new_worker_id("ORDER")
		batch = claim_next_stage2_batch(worker_id=wid, batch_size=10, now=now, branch_ids=[b1, b2])
		self.assertIsNotNone(batch)
		self.assertEqual(batch.branch_id, b1)
		self.assertEqual([e.event_id for e in batch.events], [e_open_110, e_inv_101, e_inv_105, e_close_103])
		self.assertEqual([e.fence_version for e in batch.events], [1, 1, 1, 1])

	# ------------------------------------------------------------------
	# Test 5: Real multi-connection concurrent workers claiming events
	# ------------------------------------------------------------------
	def test_05_concurrent_workers_claim_distinct_events_and_spread_across_branches(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)

		branches = [self._register_branch(f"CONC_B{i}") for i in range(1, 6)]
		expected_all_events: set[str] = set()
		for br in branches:
			for seq in range(1, 5):
				expected_all_events.add(self._insert_inbox_event(branch_id=br, branch_seq_id=seq))
		frappe.db.commit()

		# Wave 1: 5 concurrent workers racing at Barrier(5) -> must spread across all 5 branches
		# with ZERO duplicate event claims!
		wave1_wids = [self._new_worker_id(f"W1_{i}") for i in range(5)]
		barrier1 = threading.Barrier(5)
		wave1_results: list = [None] * 5
		wave1_errors: list[BaseException] = []

		def _run_claim(slot: int, wid: str, bar: threading.Barrier, out_list: list, err_list: list, allow_ovf: bool, bfilter: list[str]) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				bar.wait(timeout=15)
				out_list[slot] = claim_next_stage2_batch(
					worker_id=wid,
					batch_size=2,
					allow_overflow=allow_ovf,
					purge_expired_leases=False,
					branch_ids=bfilter,
				)
			except BaseException as exc:
				err_list.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		threads1 = [
			threading.Thread(
				target=_run_claim,
				args=(i, wave1_wids[i], barrier1, wave1_results, wave1_errors, True, branches),
			)
			for i in range(5)
		]
		for t in threads1:
			t.start()
		for t in threads1:
			t.join(timeout=30)

		self.assertEqual(wave1_errors, [], f"Wave 1 concurrency errors: {wave1_errors}")
		claimed_branches_w1 = [r.branch_id for r in wave1_results if r is not None]
		claimed_events_w1 = [e.event_id for r in wave1_results if r is not None for e in r.events]

		self.assertEqual(len(claimed_branches_w1), 5)
		self.assertEqual(set(claimed_branches_w1), set(branches), "5 concurrent workers must spread across all 5 distinct branches")
		self.assertEqual(len(claimed_events_w1), 10)
		self.assertEqual(len(set(claimed_events_w1)), 10, "Zero duplicate event claims allowed")

		# Wave 2: 5 MORE workers arrive while Wave 1 leases are still active (overflow=True) ->
		# must claim the remaining 10 events cleanly with ZERO overlap with Wave 1!
		wave2_wids = [self._new_worker_id(f"W2_{i}") for i in range(5)]
		barrier2 = threading.Barrier(5)
		wave2_results: list = [None] * 5
		wave2_errors: list[BaseException] = []

		threads2 = [
			threading.Thread(
				target=_run_claim,
				args=(i, wave2_wids[i], barrier2, wave2_results, wave2_errors, True, branches),
			)
			for i in range(5)
		]
		for t in threads2:
			t.start()
		for t in threads2:
			t.join(timeout=30)

		self.assertEqual(wave2_errors, [], f"Wave 2 concurrency errors: {wave2_errors}")
		claimed_events_w2 = [e.event_id for r in wave2_results if r is not None for e in r.events]
		self.assertEqual(len(claimed_events_w2), 10)
		self.assertEqual(set(claimed_events_w1) & set(claimed_events_w2), set())
		self.assertEqual(set(claimed_events_w1) | set(claimed_events_w2), expected_all_events)

		# Scenario B: allow_overflow=False on a single branch with 2 concurrent workers ->
		# strictly 1 worker wins, second gets None!
		solo_branch = self._register_branch("SOLO_NO_OVF")
		for seq in range(1, 7):
			self._insert_inbox_event(branch_id=solo_branch, branch_seq_id=seq)
		frappe.db.commit()

		solo_wids = [self._new_worker_id("SOLO_A"), self._new_worker_id("SOLO_B")]
		barrier_solo = threading.Barrier(2)
		solo_results: list = [None, None]
		solo_errors: list[BaseException] = []
		threads_solo = [
			threading.Thread(
				target=_run_claim,
				args=(i, solo_wids[i], barrier_solo, solo_results, solo_errors, False, [solo_branch]),
			)
			for i in range(2)
		]
		for t in threads_solo:
			t.start()
		for t in threads_solo:
			t.join(timeout=30)

		self.assertEqual(solo_errors, [])
		winners = [r for r in solo_results if r is not None]
		self.assertEqual(len(winners), 1)
		self.assertEqual(len(winners[0].events), 2)

	# ------------------------------------------------------------------
	# Test 6: Expired worker & Inbox lease recovery + max-retry DLQ
	# ------------------------------------------------------------------
	def test_06_expired_lease_recovery_and_max_retry_dead_letter(self) -> None:
		br = self._register_branch("EXPIRE")
		e_recover = self._insert_inbox_event(branch_id=br, branch_seq_id=1, retry_count=0)
		e_dlq = self._insert_inbox_event(branch_id=br, branch_seq_id=2, retry_count=4)
		frappe.db.commit()

		t0 = datetime(2026, 12, 1, 16, 0, 0)
		w1 = self._new_worker_id("CRASHED")
		batch1 = claim_next_stage2_batch(
			worker_id=w1,
			batch_size=5,
			lease_ttl_seconds=10,
			now=t0,
			branch_ids=[br],
		)
		self.assertIsNotNone(batch1)
		self.assertEqual(len(batch1.events), 2)

		# Before expiry (t0 + 5s): recovery touches 0 rows and worker lease remains intact
		t_before = t0 + timedelta(seconds=5)
		self.assertEqual(recover_expired_stage2_inbox_leases(now=t_before, max_retries=5, branch_ids=[br]), [])
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE worker_id = %s", (w1,))[0][0],
			1,
		)

		# After expiry (t0 + 15s): purge expired L4 reservation and recover expired L3 Inbox rows
		t_after = t0 + timedelta(seconds=15)
		purged = purge_expired_stage2_worker_leases(now=t_after)
		self.assertGreaterEqual(purged, 1)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE worker_id = %s", (w1,))[0][0],
			0,
		)

		recovered = recover_expired_stage2_inbox_leases(now=t_after, max_retries=5, branch_ids=[br])
		rec_map = {r["event_id"]: r for r in recovered}
		self.assertEqual(set(rec_map.keys()), {e_recover, e_dlq})
		self.assertEqual(rec_map[e_recover]["new_status"], "STAGE2_RETRY_WAIT")
		self.assertEqual(rec_map[e_recover]["new_fence_version"], 2)
		self.assertEqual(rec_map[e_recover]["retry_count"], 1)
		self.assertEqual(rec_map[e_dlq]["new_status"], "DEAD_LETTER")
		self.assertEqual(rec_map[e_dlq]["new_fence_version"], 2)
		self.assertEqual(rec_map[e_dlq]["retry_count"], 5)

		# Worker 2 cleanly reclaims ONLY e_recover (fence_version jumps 2 -> 3); e_dlq stays DEAD_LETTER
		w2 = self._new_worker_id("RECOVERY")
		batch2 = claim_next_stage2_batch(
			worker_id=w2,
			batch_size=5,
			now=t_after + timedelta(seconds=1),
			branch_ids=[br],
		)
		self.assertIsNotNone(batch2)
		self.assertEqual([e.event_id for e in batch2.events], [e_recover])
		self.assertEqual(batch2.events[0].fence_version, 3)
		self.assertNotEqual(batch2.claim_token, batch1.claim_token)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_dlq, "status"), "DEAD_LETTER")

	# ------------------------------------------------------------------
	# Test 7: Stale worker fencing prevents expired or stolen overwrites
	# ------------------------------------------------------------------
	def test_07_stale_worker_fencing_blocks_expired_and_reclaimed_commits(self) -> None:
		br = self._register_branch("FENCE")
		eid = self._insert_inbox_event(branch_id=br, branch_seq_id=1)
		frappe.db.commit()

		t0 = datetime(2026, 12, 1, 17, 0, 0)
		w1 = self._new_worker_id("STALE_W1")
		batch1 = claim_next_stage2_batch(
			worker_id=w1,
			batch_size=5,
			lease_ttl_seconds=10,
			now=t0,
			branch_ids=[br],
		)
		self.assertIsNotNone(batch1)
		ev1 = batch1.events[0]
		self.assertEqual(ev1.fence_version, 1)

		# Case A: Even BEFORE recovery runs, an expired lease fails lock_and_verify & fenced_update
		t_expired = t0 + timedelta(seconds=15)
		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
				lock_and_verify_claimed_event_in_tx(
					eid,
					worker_id=w1,
					claim_token=batch1.claim_token,
					expected_fence_version=ev1.fence_version,
					now=t_expired,
				)

		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
				fenced_update_claimed_event_in_tx(
					eid,
					worker_id=w1,
					claim_token=batch1.claim_token,
					expected_fence_version=ev1.fence_version,
					updates={"status": "STAGE2_DONE"},
					now=t_expired,
				)

		# Case B: Lease recovered & reclaimed by Worker 2 -> stale Worker 1 CANNOT overwrite Worker 2!
		recover_expired_stage2_inbox_leases(now=t_expired, branch_ids=[br])
		w2 = self._new_worker_id("NEW_W2")
		t_reclaim = t_expired + timedelta(seconds=1)
		batch2 = claim_next_stage2_batch(
			worker_id=w2,
			batch_size=5,
			lease_ttl_seconds=300,
			now=t_reclaim,
			branch_ids=[br],
		)
		self.assertIsNotNone(batch2)
		ev2 = batch2.events[0]
		self.assertEqual(ev2.fence_version, 3)

		# Zombie Worker 1 attempts a fenced commit with its old token/fence -> MUST raise FencingLostError!
		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
				fenced_update_claimed_event_in_tx(
					eid,
					worker_id=w1,
					claim_token=batch1.claim_token,
					expected_fence_version=ev1.fence_version,
					updates={"status": "PROCESSED"},
					now=t_reclaim,
				)

		# Worker 2's active claim remains 100% intact
		frappe.db.rollback()
		row_mid = frappe.db.sql(
			"SELECT status, locked_by, claim_token, fence_version FROM `tabBranch Sync Inbox` WHERE name = %s",
			(eid,),
			as_dict=True,
		)[0]
		self.assertEqual(row_mid["status"], "STAGE2_PROCESSING")
		self.assertEqual(row_mid["locked_by"], w2)
		self.assertEqual(row_mid["claim_token"], batch2.claim_token)
		self.assertEqual(int(row_mid["fence_version"]), 3)

		# Valid Worker 2 locks, verifies, and commits STAGE2_DONE cleanly (fence_version 3 -> 4)
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			locked_row = lock_and_verify_claimed_event_in_tx(
				eid,
				worker_id=w2,
				claim_token=batch2.claim_token,
				expected_fence_version=ev2.fence_version,
				now=t_reclaim + timedelta(seconds=1),
			)
			self.assertEqual(locked_row["event_id"], eid)
			new_fence = fenced_update_claimed_event_in_tx(
				eid,
				worker_id=w2,
				claim_token=batch2.claim_token,
				expected_fence_version=ev2.fence_version,
				updates={"status": "STAGE2_DONE", "warehouses_verified": 1},
				now=t_reclaim + timedelta(seconds=1),
			)
			self.assertEqual(new_fence, 4)

		frappe.db.rollback()
		row_final = frappe.db.sql(
			"SELECT status, locked_by, claim_token, lease_expires_at, fence_version, warehouses_verified "
			"FROM `tabBranch Sync Inbox` WHERE name = %s",
			(eid,),
			as_dict=True,
		)[0]
		self.assertEqual(row_final["status"], "STAGE2_DONE")
		self.assertIsNone(row_final["locked_by"])
		self.assertIsNone(row_final["claim_token"])
		self.assertIsNone(row_final["lease_expires_at"])
		self.assertEqual(int(row_final["fence_version"]), 4)
		self.assertEqual(int(row_final["warehouses_verified"]), 1)

	# ------------------------------------------------------------------
	# Test 8: Fairness rotation and claim rollback atomicity
	# ------------------------------------------------------------------
	def test_08_fairness_and_claim_rollback_atomicity(self) -> None:
		br = self._register_branch("ROLLBACK")
		eid = self._insert_inbox_event(branch_id=br, branch_seq_id=1)
		frappe.db.commit()

		wid = self._new_worker_id("RB_W1")
		real_sql = frappe.db.sql

		def _fail_on_worker_lease(*args, **kwargs):
			query = args[0] if args else kwargs.get("query")
			if isinstance(query, str) and "REPLACE INTO `jk_sync_stage2_worker_lease`" in query:
				raise RuntimeError("Injected L4 worker lease write failure")
			return real_sql(*args, **kwargs)

		with patch.object(frappe.db, "sql", side_effect=_fail_on_worker_lease):
			with self.assertRaises(RuntimeError):
				claim_next_stage2_batch(
					worker_id=wid,
					batch_size=5,
					purge_expired_leases=False,
					branch_ids=[br],
				)

		# All 3 tables (L1 fairness, L3 Inbox, L4 worker lease) MUST have rolled back atomically!
		frappe.db.rollback()
		inbox_row = frappe.db.sql(
			"SELECT status, locked_by, claim_token, fence_version FROM `tabBranch Sync Inbox` WHERE name = %s",
			(eid,),
			as_dict=True,
		)[0]
		self.assertEqual(inbox_row["status"], "RECEIVED")
		self.assertIsNone(inbox_row["locked_by"])
		self.assertIsNone(inbox_row["claim_token"])
		self.assertEqual(int(inbox_row["fence_version"]), 0)

		fair_row = frappe.db.sql(
			"SELECT last_dispatched_at FROM `jk_sync_branch_fairness` WHERE branch_id = %s",
			(br,),
			as_dict=True,
		)[0]
		self.assertEqual(str(fair_row["last_dispatched_at"]), "1970-01-01 00:00:00")

		lease_cnt = frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE worker_id = %s",
			(wid,),
		)[0][0]
		self.assertEqual(lease_cnt, 0)

	# ------------------------------------------------------------------
	# Test 9 (A2 Case 1): Concurrent claims across branches + Stage 1 inserts + zero gap-lock proof
	# ------------------------------------------------------------------
	def test_09_a2_concurrent_claims_different_branches_with_stage1_inserts_and_zero_gap_locks(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 12, 0, 0)

		# Subcase A: 2 Stage 2 claim workers on B1/B2 racing concurrently with 2 Stage 1 inserters
		b1 = self._register_branch("A2_T09_B1")
		b2 = self._register_branch("A2_T09_B2")
		init_b1 = [self._insert_inbox_event(branch_id=b1, branch_seq_id=i) for i in range(1, 5)]
		init_b2 = [self._insert_inbox_event(branch_id=b2, branch_seq_id=i) for i in range(1, 5)]
		frappe.db.commit()

		s1_b1_ids = [f"P22E-{self._run_tag}-S1B1-{i}" for i in range(10, 14)]
		s1_b2_ids = [f"P22E-{self._run_tag}-S1B2-{i}" for i in range(10, 14)]
		self._event_ids.extend(s1_b1_ids + s1_b2_ids)

		w1 = self._new_worker_id("A2_T09_W1")
		w2 = self._new_worker_id("A2_T09_W2")

		barrier = threading.Barrier(4)
		claimed_by_worker: dict[str, list[str]] = {"w1": [], "w2": []}
		errors: list[tuple[str, BaseException]] = []

		def _claim_branch_loop(label: str, wid: str, br: str) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				for step in range(4):
					batch = claim_next_stage2_batch(
						worker_id=wid,
						batch_size=2,
						now=t0 + timedelta(seconds=step),
						purge_expired_leases=False,
						branch_ids=[br],
					)
					if batch is not None:
						self.assertEqual(batch.branch_id, br)
						claimed_by_worker[label].extend(e.event_id for e in batch.events)
						release_stage2_worker_lease(wid, batch.claim_token)
			except BaseException as exc:
				errors.append((label, exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _stage1_inserter(label: str, br: str, event_ids: list[str]) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				for idx, eid in enumerate(event_ids, start=10):
					with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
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
								%s, %s, %s, 'POS Invoice', 'RECEIVED',
								%s, 'POS Invoice', %s, 'Administrator',
								20, 0, 0,
								0, 0, NULL,
								0, 1, 0, 0,
								'{"doc":{"name":"s1"}}'
							)
							""",
							(eid, t0, t0, eid, br, idx, f"hash-{eid}", f"{br}-DOC-{idx}"),
						)
			except BaseException as exc:
				errors.append((label, exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		threads = [
			threading.Thread(target=_claim_branch_loop, args=("w1", w1, b1)),
			threading.Thread(target=_claim_branch_loop, args=("w2", w2, b2)),
			threading.Thread(target=_stage1_inserter, args=("s1_b1", b1, s1_b1_ids)),
			threading.Thread(target=_stage1_inserter, args=("s1_b2", b2, s1_b2_ids)),
		]
		for t in threads:
			t.start()
		for t in threads:
			t.join(timeout=30)

		self.assertEqual(errors, [], f"Subcase A concurrent claim/insert errors: {errors}")
		# Zero overlap between branches and zero duplicate claims within a branch
		self.assertEqual(len(claimed_by_worker["w1"]), len(set(claimed_by_worker["w1"])))
		self.assertEqual(len(claimed_by_worker["w2"]), len(set(claimed_by_worker["w2"])))
		self.assertEqual(set(claimed_by_worker["w1"]) & set(claimed_by_worker["w2"]), set())
		self.assertTrue(set(init_b1).issubset(set(claimed_by_worker["w1"])))
		self.assertTrue(set(init_b2).issubset(set(claimed_by_worker["w2"])))

		frappe.db.rollback()
		all_s1 = s1_b1_ids + s1_b2_ids
		persisted = frappe.db.sql(
			"SELECT COUNT(*) FROM `tabBranch Sync Inbox` WHERE `name` IN %s",
			(tuple(all_s1),),
		)[0][0]
		self.assertEqual(persisted, len(all_s1))

		# Subcase B: Live MariaDB zero-gap-lock proof + SQL instrumentation spy.
		# While Conn 1 holds an OPEN claim transaction on br_gap (having locked & updated E1),
		# Conn 2 inserts a brand-new RECEIVED row into the EXACT SAME branch br_gap with
		# innodb_lock_wait_timeout=2 and commits BEFORE Conn 1 commits. Any secondary-index gap
		# lock on idx_inbox_s2_claim / uq_inbox_branch_seq would block/timeout Conn 2 (Error 1205).
		br_gap = self._register_branch("A2_T09_GAP")
		e_gap_1 = self._insert_inbox_event(branch_id=br_gap, branch_seq_id=1)
		e_gap_2 = self._insert_inbox_event(branch_id=br_gap, branch_seq_id=2)
		e_gap_new = f"P22E-{self._run_tag}-GAP-S1-NEW"
		self._event_ids.append(e_gap_new)
		frappe.db.commit()

		w_gap = self._new_worker_id("A2_T09_WGAP")
		claim_tx_open = threading.Event()
		s1_committed = threading.Event()
		gap_errors: list[tuple[str, BaseException]] = []
		captured_inbox_sql: list[str] = []
		gap_batch_holder: list[object] = []

		def _open_claim_and_spy() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				real_sql = frappe.local.db.sql

				def _spy_sql(*args, **kwargs):
					q = args[0] if args else kwargs.get("query", "")
					res = real_sql(*args, **kwargs)
					if isinstance(q, str):
						q_norm = " ".join(q.split())
						if "`tabBranch Sync Inbox`" in q_norm:
							captured_inbox_sql.append(q_norm)
						if "REPLACE INTO `jk_sync_stage2_worker_lease`" in q_norm:
							# Claim tx holds L1, L3 point-PK lock on E1, and L4; hold open while Conn 2 inserts!
							claim_tx_open.set()
							self.assertTrue(
								s1_committed.wait(timeout=15),
								"Conn 2 Stage 1 INSERT blocked/timed out -> secondary-index gap lock detected!",
							)
					return res

				with patch.object(frappe.local.db, "sql", side_effect=_spy_sql):
					batch = _try_claim_branch_in_strict_tx(
						branch_id=br_gap,
						expected_last_dispatched_at=None,
						require_unchanged_watermark=False,
						worker_id=w_gap,
						batch_size=1,
						lease_ttl_seconds=60,
						now=t0,
					)
					gap_batch_holder.append(batch)
			except BaseException as exc:
				claim_tx_open.set()
				gap_errors.append(("claimer", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _concurrent_stage1_insert_same_branch() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(claim_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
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
							%s, 'POS Invoice', %s, 'Administrator',
							20, 0, 0,
							0, 0, NULL,
							0, 1, 0, 0,
							'{"doc":{"name":"gap_s1"}}'
						)
						""",
						(e_gap_new, t0, t0, e_gap_new, br_gap, f"hash-{e_gap_new}", f"{br_gap}-DOC-3"),
					)
				s1_committed.set()
			except BaseException as exc:
				s1_committed.set()
				gap_errors.append(("s1_insert", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		tg1 = threading.Thread(target=_open_claim_and_spy)
		tg2 = threading.Thread(target=_concurrent_stage1_insert_same_branch)
		tg1.start()
		tg2.start()
		tg1.join(timeout=30)
		tg2.join(timeout=30)

		self.assertEqual(gap_errors, [], f"Zero-gap-lock proof failed: {gap_errors}")
		self.assertEqual(len(gap_batch_holder), 1)
		gap_batch = gap_batch_holder[0]
		self.assertIsNotNone(gap_batch)
		self.assertEqual([e.event_id for e in gap_batch.events], [e_gap_1])
		release_stage2_worker_lease(w_gap, gap_batch.claim_token)

		# SQL instrumentation proof:
		# 1. Zero secondary-index locking SELECTs (no FOR UPDATE with branch_id/ORDER BY)
		# 2. Every locking SELECT on tabBranch Sync Inbox is strictly point-PK `WHERE `name` = %s FOR UPDATE SKIP LOCKED`
		# 3. Every UPDATE on tabBranch Sync Inbox is per-row fenced with `WHERE `name` = %s` and `` `fence_version` = %s ``
		locking_selects = [q for q in captured_inbox_sql if q.startswith("SELECT ") and ("FOR UPDATE" in q or "LOCK IN SHARE MODE" in q)]
		discovery_selects = [q for q in captured_inbox_sql if q.startswith("SELECT ") and "FOR UPDATE" not in q and "LOCK IN SHARE MODE" not in q]
		inbox_updates = [q for q in captured_inbox_sql if q.startswith("UPDATE ")]

		self.assertGreaterEqual(len(discovery_selects), 1)
		for q in discovery_selects:
			self.assertNotIn("OFFSET", q)
			self.assertNotIn("FOR UPDATE", q)
		self.assertEqual(len(locking_selects), 1)
		for q in locking_selects:
			self.assertIn("WHERE `name` = %s FOR UPDATE SKIP LOCKED", q)
			self.assertNotIn("ORDER BY", q)
		self.assertEqual(len(inbox_updates), 1)
		for q in inbox_updates:
			self.assertIn("WHERE `name` = %s", q)
			self.assertIn("AND `fence_version` = %s", q)

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_gap_1, "status"), "STAGE2_PROCESSING")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_gap_2, "status"), "RECEIVED")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_gap_new, "status"), "RECEIVED")

	# ------------------------------------------------------------------
	# Test 10 (A2 Case 2): Competing claims on same branch + overflow while event is processing
	# ------------------------------------------------------------------
	def test_10_a2_competing_claims_same_branch_and_overflow_during_processing(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 12, 10, 0)

		br = self._register_branch("A2_T10")
		eids = [self._insert_inbox_event(branch_id=br, branch_seq_id=i) for i in range(1, 7)]
		frappe.db.commit()

		# Subcase A: Two workers race on same branch with allow_overflow=False -> strictly 1 winner
		w_a = self._new_worker_id("A2_T10_NOOVF_A")
		w_b = self._new_worker_id("A2_T10_NOOVF_B")
		bar_a = threading.Barrier(2)
		res_a: list[object] = [None, None]
		err_a: list[BaseException] = []

		def _race_no_ovf(slot: int, wid: str) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				bar_a.wait(timeout=15)
				res_a[slot] = claim_next_stage2_batch(
					worker_id=wid,
					batch_size=2,
					now=t0,
					allow_overflow=False,
					purge_expired_leases=False,
					branch_ids=[br],
				)
			except BaseException as exc:
				err_a.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t_a1 = threading.Thread(target=_race_no_ovf, args=(0, w_a))
		t_a2 = threading.Thread(target=_race_no_ovf, args=(1, w_b))
		t_a1.start()
		t_a2.start()
		t_a1.join(timeout=30)
		t_a2.join(timeout=30)

		self.assertEqual(err_a, [], f"Subcase A errors: {err_a}")
		winners_a = [r for r in res_a if r is not None]
		self.assertEqual(len(winners_a), 1)
		w1_batch = winners_a[0]
		self.assertEqual([e.event_id for e in w1_batch.events], eids[:2])

		# Subcase B: While winner holds active L4 lease and transitions E1 -> STAGE2_RETRY_WAIT
		# (writing into idx_inbox_s2_claim!), overflow Worker 2 concurrently claims same branch -> zero deadlocks!
		w_ovf = self._new_worker_id("A2_T10_OVF")
		bar_b = threading.Barrier(2)
		ovf_holder: list[object] = []
		err_b: list[tuple[str, BaseException]] = []

		def _w1_process_and_retry_e1() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				bar_b.wait(timeout=15)
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					lock_and_verify_claimed_event_in_tx(
						eids[0],
						worker_id=w1_batch.worker_id,
						claim_token=w1_batch.claim_token,
						expected_fence_version=w1_batch.events[0].fence_version,
						now=t0 + timedelta(seconds=1),
					)
					fenced_update_claimed_event_in_tx(
						eids[0],
						worker_id=w1_batch.worker_id,
						claim_token=w1_batch.claim_token,
						expected_fence_version=w1_batch.events[0].fence_version,
						updates={
							"status": "STAGE2_RETRY_WAIT",
							"retry_count": 1,
							"next_retry_at": t0 + timedelta(seconds=120),
						},
						now=t0 + timedelta(seconds=1),
					)
			except BaseException as exc:
				err_b.append(("w1_retry", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _w2_overflow_claim() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				bar_b.wait(timeout=15)
				ovf = claim_next_stage2_batch(
					worker_id=w_ovf,
					batch_size=2,
					now=t0 + timedelta(seconds=1),
					allow_overflow=True,
					purge_expired_leases=False,
					branch_ids=[br],
				)
				ovf_holder.append(ovf)
			except BaseException as exc:
				err_b.append(("w2_ovf", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		tb1 = threading.Thread(target=_w1_process_and_retry_e1)
		tb2 = threading.Thread(target=_w2_overflow_claim)
		tb1.start()
		tb2.start()
		tb1.join(timeout=30)
		tb2.join(timeout=30)

		release_stage2_worker_lease(w1_batch.worker_id, w1_batch.claim_token)
		self.assertEqual(err_b, [], f"Subcase B overflow/processing errors: {err_b}")
		self.assertEqual(len(ovf_holder), 1)
		w2_batch = ovf_holder[0]
		self.assertIsNotNone(w2_batch)
		self.assertEqual([e.event_id for e in w2_batch.events], eids[2:4])
		release_stage2_worker_lease(w_ovf, w2_batch.claim_token)

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eids[0], "status"), "STAGE2_RETRY_WAIT")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eids[0], "fence_version")), 2)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eids[1], "status"), "STAGE2_PROCESSING")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eids[2], "locked_by"), w_ovf)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eids[3], "locked_by"), w_ovf)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eids[4], "status"), "RECEIVED")

	# ------------------------------------------------------------------
	# Test 11 (A2 Case 3): Candidate locked by another tx between discovery and PK lock
	# ------------------------------------------------------------------
	def test_11_a2_candidate_locked_between_discovery_and_pk_lock(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 12, 20, 0)

		br = self._register_branch("A2_T11")
		e1 = self._insert_inbox_event(branch_id=br, branch_seq_id=1)
		e2 = self._insert_inbox_event(branch_id=br, branch_seq_id=2)
		e3 = self._insert_inbox_event(branch_id=br, branch_seq_id=3)
		frappe.db.commit()

		discovered = threading.Event()
		e1_locked = threading.Event()
		claim_done = threading.Event()
		errors: list[tuple[str, BaseException]] = []

		def _holder_locks_e1() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(discovered.wait(timeout=15))
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					rows = frappe.db.sql(
						"SELECT `name` FROM `tabBranch Sync Inbox` WHERE `name` = %s FOR UPDATE",
						(e1,),
					)
					self.assertEqual(len(rows), 1)
					e1_locked.set()
					self.assertTrue(claim_done.wait(timeout=15))
			except BaseException as exc:
				e1_locked.set()
				errors.append(("holder", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		holder = threading.Thread(target=_holder_locks_e1)
		holder.start()

		real_fetch = _fetch_stage2_candidate_page_in_tx

		def _fetch_then_pause(*args, **kwargs):
			page = real_fetch(*args, **kwargs)
			if not discovered.is_set():
				discovered.set()
				self.assertTrue(e1_locked.wait(timeout=15))
			return page

		wid = self._new_worker_id("A2_T11_W1")
		try:
			with patch("jk_sync.sync.stage2._fetch_stage2_candidate_page_in_tx", side_effect=_fetch_then_pause):
				batch = _try_claim_branch_in_strict_tx(
					branch_id=br,
					expected_last_dispatched_at=None,
					require_unchanged_watermark=False,
					worker_id=wid,
					batch_size=2,
					lease_ttl_seconds=60,
					now=t0,
				)
		finally:
			claim_done.set()
			holder.join(timeout=30)

		self.assertEqual(errors, [], f"Holder thread errors: {errors}")
		self.assertIsNotNone(batch)
		self.assertEqual([e.event_id for e in batch.events], [e2, e3])
		release_stage2_worker_lease(wid, batch.claim_token)

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e1, "status"), "RECEIVED")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", e1, "fence_version")), 0)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e2, "status"), "STAGE2_PROCESSING")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e3, "status"), "STAGE2_PROCESSING")

	# ------------------------------------------------------------------
	# Test 12 (A2 Case 4): Candidate becomes ineligible between discovery and PK lock
	# ------------------------------------------------------------------
	def test_12_a2_candidate_becomes_ineligible_between_discovery_and_pk_lock(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 12, 30, 0)

		br = self._register_branch("A2_T12")
		e1 = self._insert_inbox_event(branch_id=br, branch_seq_id=1)
		e2 = self._insert_inbox_event(branch_id=br, branch_seq_id=2)
		e3 = self._insert_inbox_event(branch_id=br, branch_seq_id=3)
		e4 = self._insert_inbox_event(branch_id=br, branch_seq_id=4)
		frappe.db.commit()

		discovered = threading.Event()
		mutated = threading.Event()
		errors: list[tuple[str, BaseException]] = []

		def _mutate_ineligible() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(discovered.wait(timeout=15))
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					frappe.db.sql(
						"UPDATE `tabBranch Sync Inbox` SET `status` = 'BLOCKED_BY_DEPENDENCY' WHERE `name` = %s",
						(e1,),
					)
					frappe.db.sql(
						"UPDATE `tabBranch Sync Inbox` SET `unmet_stage2_deps` = 1 WHERE `name` = %s",
						(e2,),
					)
					frappe.db.sql(
						"UPDATE `tabBranch Sync Inbox` SET `status` = 'STAGE2_RETRY_WAIT', `next_retry_at` = %s WHERE `name` = %s",
						(t0 + timedelta(seconds=120), e3),
					)
				mutated.set()
			except BaseException as exc:
				mutated.set()
				errors.append(("mutator", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		mut_thread = threading.Thread(target=_mutate_ineligible)
		mut_thread.start()

		real_fetch = _fetch_stage2_candidate_page_in_tx

		def _fetch_then_mutate(*args, **kwargs):
			page = real_fetch(*args, **kwargs)
			if not discovered.is_set():
				discovered.set()
				self.assertTrue(mutated.wait(timeout=15))
			return page

		wid = self._new_worker_id("A2_T12_W1")
		with patch("jk_sync.sync.stage2._fetch_stage2_candidate_page_in_tx", side_effect=_fetch_then_mutate):
			batch = _try_claim_branch_in_strict_tx(
				branch_id=br,
				expected_last_dispatched_at=None,
				require_unchanged_watermark=False,
				worker_id=wid,
				batch_size=2,
				lease_ttl_seconds=60,
				now=t0,
			)
		mut_thread.join(timeout=30)

		self.assertEqual(errors, [], f"Mutator errors: {errors}")
		self.assertIsNotNone(batch)
		# Live PK revalidation MUST reject e1, e2, e3 and claim ONLY e4
		self.assertEqual([e.event_id for e in batch.events], [e4])
		release_stage2_worker_lease(wid, batch.claim_token)

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e1, "status"), "BLOCKED_BY_DEPENDENCY")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", e2, "unmet_stage2_deps")), 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e2, "status"), "RECEIVED")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e3, "status"), "STAGE2_RETRY_WAIT")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e4, "status"), "STAGE2_PROCESSING")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", e4, "fence_version")), 1)

	# ------------------------------------------------------------------
	# Test 13 (A2 Case 5): Retry eligibility changing mid-pagination under REPEATABLE READ
	# ------------------------------------------------------------------
	def test_13_a2_retry_eligibility_changing_mid_pagination_under_repeatable_read(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 12, 40, 0)

		br = self._register_branch("A2_T13")
		# Page 1 (size 2): e1, e2 (temporarily PK-locked so claimer MUST paginate to Page 2)
		e1 = self._insert_inbox_event(branch_id=br, branch_seq_id=1)
		e2 = self._insert_inbox_event(branch_id=br, branch_seq_id=2)
		# e3 starts as future STAGE2_RETRY_WAIT (ineligible at Page 1 MVCC snapshot)
		e3 = self._insert_inbox_event(
			branch_id=br,
			branch_seq_id=3,
			status="STAGE2_RETRY_WAIT",
			next_retry_at=t0 + timedelta(seconds=60),
			retry_count=1,
		)
		# Page 2: e4 is ready at Page 1 MVCC snapshot
		e4 = self._insert_inbox_event(branch_id=br, branch_seq_id=4)
		frappe.db.commit()

		p1_locked = threading.Event()
		page1_fetched = threading.Event()
		e3_made_eligible = threading.Event()
		claim1_done = threading.Event()
		errors: list[tuple[str, BaseException]] = []

		def _lock_page1_rows() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					for eid in sorted((e1, e2)):
						frappe.db.sql("SELECT `name` FROM `tabBranch Sync Inbox` WHERE `name` = %s FOR UPDATE", (eid,))
					p1_locked.set()
					self.assertTrue(claim1_done.wait(timeout=15))
			except BaseException as exc:
				p1_locked.set()
				errors.append(("p1_locker", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _make_e3_retry_eligible_mid_pagination() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(page1_fetched.wait(timeout=15))
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					frappe.db.sql(
						"UPDATE `tabBranch Sync Inbox` SET `next_retry_at` = %s WHERE `name` = %s",
						(t0, e3),
					)
				e3_made_eligible.set()
			except BaseException as exc:
				e3_made_eligible.set()
				errors.append(("e3_updater", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t_lock = threading.Thread(target=_lock_page1_rows)
		t_upd = threading.Thread(target=_make_e3_retry_eligible_mid_pagination)
		t_lock.start()
		t_upd.start()
		self.assertTrue(p1_locked.wait(timeout=15))

		real_fetch = _fetch_stage2_candidate_page_in_tx
		fetch_calls = 0

		def _spy_fetch(*args, **kwargs):
			nonlocal fetch_calls
			fetch_calls += 1
			if fetch_calls == 2:
				# Pause right before Page 2 discovery until Thread 3 commits e3's new retry eligibility
				page1_fetched.set()
				self.assertTrue(e3_made_eligible.wait(timeout=15))
			return real_fetch(*args, **kwargs)

		w1 = self._new_worker_id("A2_T13_W1")
		try:
			with patch("jk_sync.sync.stage2._fetch_stage2_candidate_page_in_tx", side_effect=_spy_fetch):
				batch1 = _try_claim_branch_in_strict_tx(
					branch_id=br,
					expected_last_dispatched_at=None,
					require_unchanged_watermark=False,
					worker_id=w1,
					batch_size=1,
					lease_ttl_seconds=60,
					now=t0,
					candidate_page_size=2,
				)
		finally:
			page1_fetched.set()
			claim1_done.set()
			t_lock.join(timeout=30)
			t_upd.join(timeout=30)

		self.assertEqual(errors, [], f"Mid-pagination thread errors: {errors}")
		self.assertEqual(fetch_calls, 2)
		self.assertIsNotNone(batch1)
		# Under REPEATABLE READ snapshot consistency, Claim 1 skips locked e1/e2 and claims e4 cleanly
		self.assertEqual([e.event_id for e in batch1.events], [e4])
		release_stage2_worker_lease(w1, batch1.claim_token)

		# Immediate next claim (fresh snapshot) sees e1, e2, and newly retry-eligible e3 with zero starvation!
		w2 = self._new_worker_id("A2_T13_W2")
		batch2 = claim_next_stage2_batch(
			worker_id=w2,
			batch_size=5,
			now=t0 + timedelta(seconds=1),
			purge_expired_leases=False,
			branch_ids=[br],
		)
		self.assertIsNotNone(batch2)
		self.assertEqual([e.event_id for e in batch2.events], [e1, e2, e3])
		release_stage2_worker_lease(w2, batch2.claim_token)

		frappe.db.rollback()
		for eid in (e1, e2, e3, e4):
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "STAGE2_PROCESSING")
			self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid, "fence_version")), 1)

	# ------------------------------------------------------------------
	# Test 14 (A2 Case 6): Stale candidates skipped while later eligible candidates claimed
	# ------------------------------------------------------------------
	def test_14_a2_stale_candidates_skipped_while_later_eligible_claimed(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 12, 50, 0)

		br = self._register_branch("A2_T14")
		e1, e2, e3, e4, e5 = [self._insert_inbox_event(branch_id=br, branch_seq_id=i) for i in range(1, 6)]
		frappe.db.commit()

		discovered = threading.Event()
		stale_committed = threading.Event()
		errors: list[tuple[str, BaseException]] = []

		def _make_e1_and_e3_stale() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(discovered.wait(timeout=15))
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					frappe.db.sql(
						"""
						UPDATE `tabBranch Sync Inbox`
						SET `status` = 'STAGE2_PROCESSING', `locked_by` = 'OTHER_WORKER', `fence_version` = `fence_version` + 1
						WHERE `name` = %s
						""",
						(e1,),
					)
					frappe.db.sql(
						"UPDATE `tabBranch Sync Inbox` SET `status` = 'DEAD_LETTER' WHERE `name` = %s",
						(e3,),
					)
				stale_committed.set()
			except BaseException as exc:
				stale_committed.set()
				errors.append(("stale_updater", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t_stale = threading.Thread(target=_make_e1_and_e3_stale)
		t_stale.start()

		real_fetch = _fetch_stage2_candidate_page_in_tx

		def _fetch_pause(*args, **kwargs):
			page = real_fetch(*args, **kwargs)
			if not discovered.is_set():
				discovered.set()
				self.assertTrue(stale_committed.wait(timeout=15))
			return page

		wid = self._new_worker_id("A2_T14_W1")
		with patch("jk_sync.sync.stage2._fetch_stage2_candidate_page_in_tx", side_effect=_fetch_pause):
			batch = _try_claim_branch_in_strict_tx(
				branch_id=br,
				expected_last_dispatched_at=None,
				require_unchanged_watermark=False,
				worker_id=wid,
				batch_size=2,
				lease_ttl_seconds=60,
				now=t0,
			)
		t_stale.join(timeout=30)

		self.assertEqual(errors, [], f"Stale updater errors: {errors}")
		self.assertIsNotNone(batch)
		self.assertEqual([e.event_id for e in batch.events], [e2, e4])
		release_stage2_worker_lease(wid, batch.claim_token)

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e1, "locked_by"), "OTHER_WORKER")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e2, "locked_by"), wid)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e3, "status"), "DEAD_LETTER")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e4, "locked_by"), wid)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e5, "status"), "RECEIVED")

	# ------------------------------------------------------------------
	# Test 15 (A2 Case 7): Multi-page NULL-safe keyset pagination + scan limit cap
	# ------------------------------------------------------------------
	def test_15_a2_multipage_keyset_pagination_with_null_branch_seq_id_and_scan_cap(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 13, 0, 0)

		# Subcase A: 8 events across 4 pages (page_size=2) testing ALL NULL/non-NULL/priority cursor transitions:
		# Page 1: (10, NULL, A), (10, 10, B)       -> cursor ends on non-NULL seq=10
		# Page 2: (20, NULL, A), (20, NULL, B)     -> cursor ends on NULL seq (with another non-NULL at prio 20!)
		# Page 3: (20, 21, C),   (20, 22, D)       -> cursor transitions NULL -> non-NULL at same prio 20!
		# Page 4: (30, NULL, A), (30, 30, B)       -> cursor transitions prio 20 -> prio 30 with NULL!
		br = self._register_branch("A2_T15")
		p10_null = self._insert_inbox_event(
			branch_id=br, branch_seq_id=None, stage2_priority=10, event_id=f"P22E-{self._run_tag}-P10-A"
		)
		p10_seq1 = self._insert_inbox_event(
			branch_id=br, branch_seq_id=10, stage2_priority=10, event_id=f"P22E-{self._run_tag}-P10-B"
		)
		p20_null_a = self._insert_inbox_event(
			branch_id=br, branch_seq_id=None, stage2_priority=20, event_id=f"P22E-{self._run_tag}-P20-A"
		)
		p20_null_b = self._insert_inbox_event(
			branch_id=br, branch_seq_id=None, stage2_priority=20, event_id=f"P22E-{self._run_tag}-P20-B"
		)
		p20_seq1 = self._insert_inbox_event(
			branch_id=br, branch_seq_id=21, stage2_priority=20, event_id=f"P22E-{self._run_tag}-P20-C"
		)
		p20_seq2 = self._insert_inbox_event(
			branch_id=br, branch_seq_id=22, stage2_priority=20, event_id=f"P22E-{self._run_tag}-P20-D"
		)
		p30_null = self._insert_inbox_event(
			branch_id=br, branch_seq_id=None, stage2_priority=30, event_id=f"P22E-{self._run_tag}-P30-A"
		)
		p30_seq1 = self._insert_inbox_event(
			branch_id=br, branch_seq_id=30, stage2_priority=30, event_id=f"P22E-{self._run_tag}-P30-B"
		)
		frappe.db.commit()

		# Lock first 5 events from Conn 2 so Worker 1 MUST traverse Pages 1 -> 2 -> 3 -> 4 via NULL-safe keyset cursor!
		locked_first_five = [p10_null, p10_seq1, p20_null_a, p20_null_b, p20_seq1]
		five_locked = threading.Event()
		release_five = threading.Event()
		errors: list[tuple[str, BaseException]] = []

		def _lock_five() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					for eid in sorted(locked_first_five):
						frappe.db.sql("SELECT `name` FROM `tabBranch Sync Inbox` WHERE `name` = %s FOR UPDATE", (eid,))
					five_locked.set()
					self.assertTrue(release_five.wait(timeout=15))
			except BaseException as exc:
				five_locked.set()
				errors.append(("lock_five", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t_l5 = threading.Thread(target=_lock_five)
		t_l5.start()
		self.assertTrue(five_locked.wait(timeout=15))

		# Also verify NULL -> NULL cursor boundary directly with page_size=1 on discovery queries
		seen_sql: list[str] = []
		real_sql = frappe.local.db.sql

		def _spy_keyset(*args, **kwargs):
			q = args[0] if args else kwargs.get("query", "")
			if isinstance(q, str) and "`tabBranch Sync Inbox`" in q:
				seen_sql.append(" ".join(q.split()))
			return real_sql(*args, **kwargs)

		w1 = self._new_worker_id("A2_T15_W1")
		try:
			with patch.object(frappe.local.db, "sql", side_effect=_spy_keyset):
				batch_p = _try_claim_branch_in_strict_tx(
					branch_id=br,
					expected_last_dispatched_at=None,
					require_unchanged_watermark=False,
					worker_id=w1,
					batch_size=2,
					lease_ttl_seconds=60,
					now=t0,
					candidate_page_size=2,
				)
		finally:
			release_five.set()
			t_l5.join(timeout=30)

		self.assertEqual(errors, [], f"Multi-page locker errors: {errors}")
		self.assertIsNotNone(batch_p)
		# Claimed exact 6th and 7th events across NULL/non-NULL priority boundaries!
		self.assertEqual([e.event_id for e in batch_p.events], [p20_seq2, p30_null])
		release_stage2_worker_lease(w1, batch_p.claim_token)

		# Confirm ZERO OFFSET clauses and ZERO secondary-index FOR UPDATE scans
		for q in seen_sql:
			self.assertNotIn("OFFSET", q)
			if q.startswith("SELECT ") and "FOR UPDATE" in q:
				self.assertIn("WHERE `name` = %s FOR UPDATE SKIP LOCKED", q)

		# After unlocking first 5, draining with page_size=1 tests NULL->NULL boundary ((20,NULL,A)->(20,NULL,B))!
		w2 = self._new_worker_id("A2_T15_W2")
		batch_rem = _try_claim_branch_in_strict_tx(
			branch_id=br,
			expected_last_dispatched_at=None,
			require_unchanged_watermark=False,
			worker_id=w2,
			batch_size=10,
			lease_ttl_seconds=60,
			now=t0 + timedelta(seconds=1),
			candidate_page_size=1,
		)
		self.assertIsNotNone(batch_rem)
		self.assertEqual(
			[e.event_id for e in batch_rem.events],
			[p10_null, p10_seq1, p20_null_a, p20_null_b, p20_seq1, p30_seq1],
		)
		release_stage2_worker_lease(w2, batch_rem.claim_token)

		# Subcase B: max_scan_pages cap behavior (0 claimed -> None + untouched L1/L4; partial claimed -> returned)
		br_cap = self._register_branch("A2_T15_CAP")
		cap_eids = [self._insert_inbox_event(branch_id=br_cap, branch_seq_id=i) for i in range(1, 7)]
		frappe.db.commit()

		# Lock events 1..4 (Pages 1 & 2 with page_size=2); max_scan_pages=2 must return None with untouched L1/L4
		cap_locked = threading.Event()
		cap_release = threading.Event()
		cap_errors: list[tuple[str, BaseException]] = []

		def _lock_cap(targets: list[str], ev_locked: threading.Event, ev_rel: threading.Event) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					for eid in sorted(targets):
						frappe.db.sql("SELECT `name` FROM `tabBranch Sync Inbox` WHERE `name` = %s FOR UPDATE", (eid,))
					ev_locked.set()
					self.assertTrue(ev_rel.wait(timeout=15))
			except BaseException as exc:
				ev_locked.set()
				cap_errors.append(("cap_lock", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		tc1 = threading.Thread(target=_lock_cap, args=(cap_eids[:4], cap_locked, cap_release))
		tc1.start()
		self.assertTrue(cap_locked.wait(timeout=15))

		w_cap0 = self._new_worker_id("A2_T15_CAP0")
		try:
			none_batch = _try_claim_branch_in_strict_tx(
				branch_id=br_cap,
				expected_last_dispatched_at=None,
				require_unchanged_watermark=False,
				worker_id=w_cap0,
				batch_size=2,
				lease_ttl_seconds=60,
				now=t0,
				candidate_page_size=2,
				max_scan_pages=2,
			)
		finally:
			cap_release.set()
			tc1.join(timeout=30)

		self.assertEqual(cap_errors, [])
		self.assertIsNone(none_batch)
		frappe.db.rollback()
		# L1 watermark untouched (still epoch) and zero L4 lease written!
		self.assertEqual(
			str(frappe.db.sql("SELECT `last_dispatched_at` FROM `jk_sync_branch_fairness` WHERE `branch_id` = %s", (br_cap,))[0][0]),
			"1970-01-01 00:00:00",
		)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` = %s", (w_cap0,))[0][0],
			0,
		)

		# Now lock events 2..4 (leaving event 1 unlocked on Page 1, Pages 1..2 scanned with max_scan_pages=2):
		# Must return the 1 claimed event cleanly when scan limit is reached!
		cap2_locked = threading.Event()
		cap2_release = threading.Event()
		tc2 = threading.Thread(target=_lock_cap, args=(cap_eids[1:4], cap2_locked, cap2_release))
		tc2.start()
		self.assertTrue(cap2_locked.wait(timeout=15))

		w_cap1 = self._new_worker_id("A2_T15_CAP1")
		try:
			partial_batch = _try_claim_branch_in_strict_tx(
				branch_id=br_cap,
				expected_last_dispatched_at=None,
				require_unchanged_watermark=False,
				worker_id=w_cap1,
				batch_size=2,
				lease_ttl_seconds=60,
				now=t0,
				candidate_page_size=2,
				max_scan_pages=2,
			)
		finally:
			cap2_release.set()
			tc2.join(timeout=30)

		self.assertEqual(cap_errors, [])
		self.assertIsNotNone(partial_batch)
		self.assertEqual([e.event_id for e in partial_batch.events], [cap_eids[0]])
		release_stage2_worker_lease(w_cap1, partial_batch.claim_token)

	# ------------------------------------------------------------------
	# Test 16 (A2 Case 8): Lease expiration & reclaim while older worker is still processing
	# ------------------------------------------------------------------
	def test_16_a2_lease_expiration_and_reclaim_while_older_worker_processing(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 13, 10, 0)

		br = self._register_branch("A2_T16")
		eid = self._insert_inbox_event(branch_id=br, branch_seq_id=1)
		frappe.db.commit()

		w1 = self._new_worker_id("A2_T16_OLD")
		w2 = self._new_worker_id("A2_T16_NEW")
		b1 = claim_next_stage2_batch(
			worker_id=w1, batch_size=5, lease_ttl_seconds=10, now=t0, branch_ids=[br]
		)
		self.assertIsNotNone(b1)
		self.assertEqual(b1.events[0].fence_version, 1)

		# Simulate older worker mid-processing (outside DB lock, e.g. slow ERPNext work),
		# lease expires at t0+10s; Conn 2 recovers and reclaims via two-stage PK claimer before w1 commits.
		pre_expiry_verified = threading.Event()
		reclaimed_ev = threading.Event()
		w2_batch_holder: list[object] = []
		w1_fencing_err: list[BaseException] = []
		unexpected: list[tuple[str, BaseException]] = []
		t_exp = t0 + timedelta(seconds=20)

		def _older_worker_slow_commit() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				# Verify ownership before expiry
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					lock_and_verify_claimed_event_in_tx(
						eid,
						worker_id=w1,
						claim_token=b1.claim_token,
						expected_fence_version=1,
						now=t0 + timedelta(seconds=2),
					)
				pre_expiry_verified.set()
				# Wait while lease expires & Conn 2 recovers/reclaims
				self.assertTrue(reclaimed_ev.wait(timeout=15))
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					fenced_update_claimed_event_in_tx(
						eid,
						worker_id=w1,
						claim_token=b1.claim_token,
						expected_fence_version=1,
						updates={"status": "STAGE2_DONE"},
						now=t_exp + timedelta(seconds=2),
					)
			except FencingLostError as exc:
				w1_fencing_err.append(exc)
			except BaseException as exc:
				pre_expiry_verified.set()
				unexpected.append(("w1", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _recover_and_reclaim_w2() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(pre_expiry_verified.wait(timeout=15))
				rec = recover_expired_stage2_inbox_leases(now=t_exp, branch_ids=[br])
				self.assertEqual(len(rec), 1)
				self.assertEqual(rec[0]["new_fence_version"], 2)
				b2 = claim_next_stage2_batch(
					worker_id=w2,
					batch_size=5,
					lease_ttl_seconds=300,
					now=t_exp + timedelta(seconds=1),
					branch_ids=[br],
				)
				w2_batch_holder.append(b2)
				reclaimed_ev.set()
			except BaseException as exc:
				reclaimed_ev.set()
				unexpected.append(("w2", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t1 = threading.Thread(target=_older_worker_slow_commit)
		t2 = threading.Thread(target=_recover_and_reclaim_w2)
		t1.start()
		t2.start()
		t1.join(timeout=30)
		t2.join(timeout=30)

		self.assertEqual(unexpected, [], f"Unexpected errors: {unexpected}")
		self.assertEqual(len(w1_fencing_err), 1)
		self.assertEqual(len(w2_batch_holder), 1)
		b2 = w2_batch_holder[0]
		self.assertIsNotNone(b2)
		self.assertEqual(b2.events[0].fence_version, 3)
		release_stage2_worker_lease(w2, b2.claim_token)

		frappe.db.rollback()
		row = frappe.db.get_value(
			"Branch Sync Inbox", eid, ["status", "locked_by", "claim_token", "fence_version"], as_dict=True
		)
		self.assertEqual(row["status"], "STAGE2_PROCESSING")
		self.assertEqual(row["locked_by"], w2)
		self.assertEqual(row["claim_token"], b2.claim_token)
		self.assertEqual(int(row["fence_version"]), 3)

	# ------------------------------------------------------------------
	# Test 17 (A2 Case 9): Fencing protection after newer worker takes ownership
	# ------------------------------------------------------------------
	def test_17_a2_fencing_protection_after_newer_worker_takes_ownership(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 13, 20, 0)

		br = self._register_branch("A2_T17")
		eid = self._insert_inbox_event(branch_id=br, branch_seq_id=1)
		frappe.db.commit()

		w1 = self._new_worker_id("A2_T17_STALE")
		w2 = self._new_worker_id("A2_T17_OWNER")
		b1 = claim_next_stage2_batch(worker_id=w1, batch_size=5, lease_ttl_seconds=10, now=t0, branch_ids=[br])
		t_exp = t0 + timedelta(seconds=20)
		recover_expired_stage2_inbox_leases(now=t_exp, branch_ids=[br])
		b2 = claim_next_stage2_batch(
			worker_id=w2, batch_size=5, lease_ttl_seconds=300, now=t_exp + timedelta(seconds=1), branch_ids=[br]
		)
		self.assertIsNotNone(b2)
		self.assertEqual(b2.events[0].fence_version, 3)

		barrier = threading.Barrier(2)
		stale_errors: list[str] = []
		owner_fence: list[int] = []
		unexpected: list[tuple[str, BaseException]] = []

		def _stale_worker_attack() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				try:
					with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
						lock_and_verify_claimed_event_in_tx(
							eid,
							worker_id=w1,
							claim_token=b1.claim_token,
							expected_fence_version=b1.events[0].fence_version,
							now=t_exp + timedelta(seconds=2),
						)
				except FencingLostError:
					stale_errors.append("lock_and_verify")
				try:
					with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
						fenced_update_claimed_event_in_tx(
							eid,
							worker_id=w1,
							claim_token=b1.claim_token,
							expected_fence_version=b1.events[0].fence_version,
							updates={"status": "PROCESSED"},
							now=t_exp + timedelta(seconds=2),
						)
				except FencingLostError:
					stale_errors.append("fenced_update")
			except BaseException as exc:
				unexpected.append(("stale", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _new_owner_complete() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					lock_and_verify_claimed_event_in_tx(
						eid,
						worker_id=w2,
						claim_token=b2.claim_token,
						expected_fence_version=b2.events[0].fence_version,
						now=t_exp + timedelta(seconds=2),
					)
					nf = fenced_update_claimed_event_in_tx(
						eid,
						worker_id=w2,
						claim_token=b2.claim_token,
						expected_fence_version=b2.events[0].fence_version,
						updates={"status": "STAGE2_DONE", "warehouses_verified": 1},
						now=t_exp + timedelta(seconds=2),
					)
					owner_fence.append(nf)
			except BaseException as exc:
				unexpected.append(("owner", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		ts = threading.Thread(target=_stale_worker_attack)
		to = threading.Thread(target=_new_owner_complete)
		ts.start()
		to.start()
		ts.join(timeout=30)
		to.join(timeout=30)
		release_stage2_worker_lease(w2, b2.claim_token)

		self.assertEqual(unexpected, [], f"Unexpected fencing errors: {unexpected}")
		self.assertEqual(stale_errors, ["lock_and_verify", "fenced_update"])
		self.assertEqual(owner_fence, [4])

		frappe.db.rollback()
		row = frappe.db.get_value(
			"Branch Sync Inbox",
			eid,
			["status", "locked_by", "claim_token", "fence_version", "warehouses_verified"],
			as_dict=True,
		)
		self.assertEqual(row["status"], "STAGE2_DONE")
		self.assertIsNone(row["locked_by"])
		self.assertIsNone(row["claim_token"])
		self.assertEqual(int(row["fence_version"]), 4)
		self.assertEqual(int(row["warehouses_verified"]), 1)

	# ------------------------------------------------------------------
	# Test 18 (A2 Case 10): Branch fairness under sustained contention & concurrent Stage 1 inserts
	# ------------------------------------------------------------------
	def test_18_a2_branch_fairness_under_sustained_contention_and_concurrent_stage1_inserts(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 13, 30, 0)

		b_busy = self._register_branch("A2_T18_0_BUSY")
		b_quiet = [self._register_branch(f"A2_T18_{i}_QUIET") for i in range(1, 4)]
		all_branches = [b_busy] + b_quiet

		expected_events: set[str] = set()
		for seq in range(1, 17):
			expected_events.add(self._insert_inbox_event(branch_id=b_busy, branch_seq_id=seq))
		for qb in b_quiet:
			for seq in range(1, 5):
				expected_events.add(self._insert_inbox_event(branch_id=qb, branch_seq_id=seq))
		frappe.db.commit()

		# 8 more events will be concurrently inserted into b_busy during Wave 1..N!
		s1_extra = [f"P22E-{self._run_tag}-FAIR-S1-{seq}" for seq in range(101, 109)]
		self._event_ids.extend(s1_extra)
		expected_events.update(s1_extra)

		# Wave 1: 4 concurrent workers + 1 Stage 1 inserter behind Barrier(5)
		wids = [self._new_worker_id(f"A2_T18_W{i}") for i in range(4)]
		wave1_barrier = threading.Barrier(5)
		wave1_branches: list[str | None] = [None] * 4
		all_claimed_lock = threading.Lock()
		all_claimed: list[str] = []
		errors: list[tuple[str, BaseException]] = []
		s1_done = threading.Event()

		def _worker_loop(slot: int, wid: str) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				wave1_barrier.wait(timeout=15)
				# First claim (Wave 1): spread across all 4 distinct branches!
				b = claim_next_stage2_batch(
					worker_id=wid,
					batch_size=2,
					now=t0,
					allow_overflow=True,
					purge_expired_leases=False,
					branch_ids=all_branches,
				)
				if b is not None:
					wave1_branches[slot] = b.branch_id
					with all_claimed_lock:
						all_claimed.extend(e.event_id for e in b.events)
					release_stage2_worker_lease(wid, b.claim_token)

				# Sustained rounds until queue drained AND Stage 1 inserter finishes
				step = 1
				while True:
					nxt = claim_next_stage2_batch(
						worker_id=wid,
						batch_size=2,
						now=t0 + timedelta(milliseconds=step * 25 + slot),
						allow_overflow=True,
						purge_expired_leases=False,
						branch_ids=all_branches,
					)
					step += 1
					if nxt is not None:
						with all_claimed_lock:
							all_claimed.extend(e.event_id for e in nxt.events)
						release_stage2_worker_lease(wid, nxt.claim_token)
					elif s1_done.is_set():
						# Final check after s1_done to drain any last inserted events
						final_b = claim_next_stage2_batch(
							worker_id=wid,
							batch_size=2,
							now=t0 + timedelta(milliseconds=step * 25 + slot),
							allow_overflow=True,
							purge_expired_leases=False,
							branch_ids=all_branches,
						)
						if final_b is not None:
							with all_claimed_lock:
								all_claimed.extend(e.event_id for e in final_b.events)
							release_stage2_worker_lease(wid, final_b.claim_token)
						else:
							break
			except BaseException as exc:
				errors.append((f"w{slot}", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _busy_stage1_inserter() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				wave1_barrier.wait(timeout=15)
				for idx, eid in enumerate(s1_extra, start=101):
					with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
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
								%s, %s, %s, 'POS Invoice', 'RECEIVED',
								%s, 'POS Invoice', %s, 'Administrator',
								20, 0, 0,
								0, 0, NULL,
								0, 1, 0, 0,
								'{"doc":{"name":"fair_s1"}}'
							)
							""",
							(eid, t0, t0, eid, b_busy, idx, f"hash-{eid}", f"{b_busy}-DOC-{idx}"),
						)
			except BaseException as exc:
				errors.append(("s1_inserter", exc))
			finally:
				s1_done.set()
				try:
					frappe.destroy()
				except Exception:
					pass

		threads = [threading.Thread(target=_worker_loop, args=(i, wids[i])) for i in range(4)]
		threads.append(threading.Thread(target=_busy_stage1_inserter))
		for t in threads:
			t.start()
		for t in threads:
			t.join(timeout=45)

		self.assertEqual(errors, [], f"Sustained fairness contention errors: {errors}")
		# Wave 1 spread across all 4 distinct branches (busy branch never starved quiet branches!)
		self.assertEqual(set(wave1_branches), set(all_branches))
		# Every single event (16 + 12 + 8 = 36) claimed strictly once (zero duplicates, zero lost events)
		self.assertEqual(len(all_claimed), len(expected_events))
		self.assertEqual(len(set(all_claimed)), len(expected_events))
		self.assertEqual(set(all_claimed), expected_events)

		frappe.db.rollback()
		# All 4 branches rotated fairness timestamps forward monotonically, zero leftover leases
		fair_rows = frappe.db.sql(
			"SELECT `branch_id`, `last_dispatched_at` FROM `jk_sync_branch_fairness` WHERE `branch_id` IN %s",
			(tuple(all_branches),),
			as_dict=True,
		)
		self.assertEqual(len(fair_rows), 4)
		for row in fair_rows:
			self.assertGreaterEqual(row["last_dispatched_at"], t0)
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` IN %s",
				(tuple(all_branches),),
			)[0][0],
			0,
		)

	# ------------------------------------------------------------------
	# Test 19 (Phase D Cases 1 & 3): Stage 1 INSERT and A2 claim proceed while recovery tx is OPEN
	# ------------------------------------------------------------------
	def test_19_phase_d_stage1_insert_and_a2_claim_proceed_while_recovery_tx_open(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 14, 0, 0)
		t_exp = t0 + timedelta(seconds=20)

		br = self._register_branch("PHD_T19")
		e_exp = self._insert_inbox_event(branch_id=br, branch_seq_id=1)
		e_ready = self._insert_inbox_event(branch_id=br, branch_seq_id=2)
		e_s1_new = f"P22E-{self._run_tag}-PHD19-S1"
		self._event_ids.append(e_s1_new)
		frappe.db.commit()

		# Claim ONLY e_exp with a 10s lease so e_exp is expired at t_exp while e_ready stays RECEIVED
		w_old = self._new_worker_id("PHD_T19_OLD")
		b_old = claim_next_stage2_batch(
			worker_id=w_old, batch_size=1, lease_ttl_seconds=10, now=t0, branch_ids=[br]
		)
		self.assertIsNotNone(b_old)
		self.assertEqual([e.event_id for e in b_old.events], [e_exp])
		release_stage2_worker_lease(w_old, b_old.claim_token)

		recovery_tx_open = threading.Event()
		s1_done = threading.Event()
		claim_done = threading.Event()
		captured_sql: list[str] = []
		rec_holder: list[list[dict]] = []
		claim_holder: list[object] = []
		errors: list[tuple[str, BaseException]] = []

		w_claim = self._new_worker_id("PHD_T19_CLAIM")

		def _recovery_tx_held_open() -> None:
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
							# Recovery holds open tx AFTER discovery, point-PK lock, and fenced L3 UPDATE!
							recovery_tx_open.set()
							self.assertTrue(
								s1_done.wait(timeout=15),
								"Stage 1 INSERT blocked while recovery tx was open -> gap lock detected!",
							)
							self.assertTrue(
								claim_done.wait(timeout=15),
								"A2 claim blocked while recovery tx was open -> gap lock detected!",
							)
					return res

				with patch.object(frappe.local.db, "sql", side_effect=_spy):
					rec_holder.append(
						recover_expired_stage2_inbox_leases(now=t_exp, max_retries=5, branch_ids=[br])
					)
			except BaseException as exc:
				recovery_tx_open.set()
				errors.append(("recovery", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _stage1_insert_while_open() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(recovery_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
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
							%s, 'POS Invoice', %s, 'Administrator',
							20, 0, 0,
							0, 0, NULL,
							0, 1, 0, 0,
							'{"doc":{"name":"phd_s1"}}'
						)
						""",
						(e_s1_new, t_exp, t_exp, e_s1_new, br, f"hash-{e_s1_new}", f"{br}-DOC-3"),
					)
				s1_done.set()
			except BaseException as exc:
				s1_done.set()
				errors.append(("stage1_insert", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _a2_claim_while_open() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(recovery_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				b = claim_next_stage2_batch(
					worker_id=w_claim,
					batch_size=1,
					lease_ttl_seconds=60,
					now=t_exp,
					purge_expired_leases=False,
					branch_ids=[br],
				)
				claim_holder.append(b)
				claim_done.set()
			except BaseException as exc:
				claim_done.set()
				errors.append(("a2_claim", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t_rec = threading.Thread(target=_recovery_tx_held_open)
		t_s1 = threading.Thread(target=_stage1_insert_while_open)
		t_cl = threading.Thread(target=_a2_claim_while_open)
		t_rec.start()
		t_s1.start()
		t_cl.start()
		t_rec.join(timeout=30)
		t_s1.join(timeout=30)
		t_cl.join(timeout=30)

		self.assertEqual(errors, [], f"Concurrent open-recovery errors: {errors}")
		self.assertEqual(len(rec_holder), 1)
		self.assertEqual([r["event_id"] for r in rec_holder[0]], [e_exp])
		self.assertEqual(len(claim_holder), 1)
		b_claim = claim_holder[0]
		self.assertIsNotNone(b_claim)
		self.assertEqual([e.event_id for e in b_claim.events], [e_ready])
		release_stage2_worker_lease(w_claim, b_claim.claim_token)

		# SQL audit: non-locking discovery (no FOR UPDATE, no OFFSET), point-PK locking only, strengthened UPDATE
		disc_sql = [q for q in captured_sql if q.startswith("SELECT ") and "FOR UPDATE" not in q and "LOCK IN SHARE MODE" not in q]
		lock_sql = [q for q in captured_sql if q.startswith("SELECT ") and ("FOR UPDATE" in q or "LOCK IN SHARE MODE" in q)]
		upd_sql = [q for q in captured_sql if q.startswith("UPDATE ")]

		self.assertGreaterEqual(len(disc_sql), 1)
		for q in disc_sql:
			self.assertNotIn("OFFSET", q)
			self.assertNotIn("FOR UPDATE", q)
		self.assertEqual(len(lock_sql), 1)
		for q in lock_sql:
			self.assertIn("WHERE `name` = %s FOR UPDATE SKIP LOCKED", q)
			self.assertNotIn("ORDER BY", q)
		self.assertEqual(len(upd_sql), 1)
		self.assertIn("AND `fence_version` = %s", upd_sql[0])
		self.assertIn("AND `lease_expires_at` IS NOT NULL", upd_sql[0])
		self.assertIn("AND `lease_expires_at` <= %s", upd_sql[0])

		frappe.db.rollback()
		row_exp = frappe.db.get_value(
			"Branch Sync Inbox",
			e_exp,
			["status", "retry_count", "next_retry_at", "fence_version", "locked_by", "claim_token", "lease_expires_at"],
			as_dict=True,
		)
		self.assertEqual(row_exp["status"], "STAGE2_RETRY_WAIT")
		self.assertEqual(int(row_exp["retry_count"]), 1)
		self.assertEqual(row_exp["next_retry_at"], t_exp)
		self.assertEqual(int(row_exp["fence_version"]), 2)
		self.assertIsNone(row_exp["locked_by"])
		self.assertIsNone(row_exp["claim_token"])
		self.assertIsNone(row_exp["lease_expires_at"])

		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_ready, "status"), "STAGE2_PROCESSING")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_ready, "locked_by"), w_claim)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_s1_new, "status"), "RECEIVED")

	# ------------------------------------------------------------------
	# Test 20 (Phase D Cases 2, 14, 15, 16): Concurrent recovery workers, retry/DLQ & zero duplicate L10
	# ------------------------------------------------------------------
	def test_20_phase_d_concurrent_recovery_workers_disjoint_and_no_duplicate_dlq(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 14, 10, 0)
		t_exp = t0 + timedelta(seconds=20)

		br = self._register_branch("PHD_T20")
		retry_eids = [self._insert_inbox_event(branch_id=br, branch_seq_id=i, retry_count=1) for i in range(1, 4)]
		dlq_eids = [self._insert_inbox_event(branch_id=br, branch_seq_id=i, retry_count=4) for i in range(4, 7)]
		all_eids = retry_eids + dlq_eids
		frappe.db.commit()

		w0 = self._new_worker_id("PHD_T20_CRASHED")
		b0 = claim_next_stage2_batch(
			worker_id=w0, batch_size=10, lease_ttl_seconds=10, now=t0, branch_ids=[br]
		)
		self.assertIsNotNone(b0)
		self.assertEqual(len(b0.events), 6)
		release_stage2_worker_lease(w0, b0.claim_token)

		barrier = threading.Barrier(2)
		rec_results: list[list[dict]] = [[], []]
		errors: list[tuple[int, BaseException]] = []

		def _recover_worker(slot: int) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				rec_results[slot] = recover_expired_stage2_inbox_leases(
					now=t_exp, max_retries=5, branch_ids=[br]
				)
			except BaseException as exc:
				errors.append((slot, exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t1 = threading.Thread(target=_recover_worker, args=(0,))
		t2 = threading.Thread(target=_recover_worker, args=(1,))
		t1.start()
		t2.start()
		t1.join(timeout=30)
		t2.join(timeout=30)

		self.assertEqual(errors, [], f"Concurrent recovery worker errors: {errors}")
		ids_0 = [r["event_id"] for r in rec_results[0]]
		ids_1 = [r["event_id"] for r in rec_results[1]]
		self.assertEqual(set(ids_0) & set(ids_1), set(), "Concurrent recovery workers must recover disjoint sets")
		self.assertEqual(set(ids_0) | set(ids_1), set(all_eids), "All 6 expired leases must be recovered")

		frappe.db.rollback()
		for eid in retry_eids:
			row = frappe.db.get_value(
				"Branch Sync Inbox",
				eid,
				["status", "retry_count", "next_retry_at", "fence_version", "locked_by", "claim_token", "lease_expires_at"],
				as_dict=True,
			)
			self.assertEqual(row["status"], "STAGE2_RETRY_WAIT")
			self.assertEqual(int(row["retry_count"]), 2)
			self.assertEqual(row["next_retry_at"], t_exp)
			self.assertEqual(int(row["fence_version"]), 2)
			self.assertIsNone(row["locked_by"])
			self.assertIsNone(row["claim_token"])
			self.assertIsNone(row["lease_expires_at"])

		for seq_idx, eid in enumerate(dlq_eids, start=4):
			row = frappe.db.get_value(
				"Branch Sync Inbox",
				eid,
				["status", "retry_count", "next_retry_at", "failed_stage", "fence_version", "locked_by", "claim_token", "lease_expires_at"],
				as_dict=True,
			)
			self.assertEqual(row["status"], "DEAD_LETTER")
			self.assertEqual(int(row["retry_count"]), 5)
			self.assertIsNone(row["next_retry_at"])
			self.assertEqual(row["failed_stage"], "STAGE2")
			self.assertEqual(int(row["fence_version"]), 2)
			self.assertIsNone(row["locked_by"])
			self.assertIsNone(row["claim_token"])
			self.assertIsNone(row["lease_expires_at"])

			docname = f"{br}-DOC-{seq_idx}"
			anchor = frappe.db.sql(
				"SELECT `own_dead_letter_event_id`, `blocked_by_upstream` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
				(f"POS Invoice::{docname}",),
				as_dict=True,
			)
			self.assertEqual(len(anchor), 1)
			self.assertEqual(anchor[0]["own_dead_letter_event_id"], eid)
			self.assertEqual(int(anchor[0]["blocked_by_upstream"]), 1)

			l10_cnt = frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = 'POS Invoice' AND `root_docname` = %s AND `status` = 'PENDING'",
				(docname,),
			)[0][0]
			self.assertEqual(l10_cnt, 1, f"Expected exactly 1 PENDING L10 task for {docname}")

	# ------------------------------------------------------------------
	# Test 21 (Phase D Cases 4 & 5): Concurrent lease renewal between discovery and PK lock + stale worker rejection
	# ------------------------------------------------------------------
	def test_21_phase_d_concurrent_lease_renewal_between_discovery_and_pk_lock_skipped(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 14, 20, 0)
		t_exp = t0 + timedelta(seconds=10)  # exact expiry of 10s lease

		br = self._register_branch("PHD_T21")
		e1 = self._insert_inbox_event(branch_id=br, branch_seq_id=1, event_id=f"P22E-{self._run_tag}-REN-1")
		e2 = self._insert_inbox_event(branch_id=br, branch_seq_id=2, event_id=f"P22E-{self._run_tag}-REN-2")
		frappe.db.commit()

		w1 = self._new_worker_id("PHD_T21_W1")
		b1 = claim_next_stage2_batch(
			worker_id=w1, batch_size=5, lease_ttl_seconds=10, now=t0, branch_ids=[br]
		)
		self.assertIsNotNone(b1)
		self.assertEqual([e.event_id for e in b1.events], [e1, e2])

		discovered = threading.Event()
		renewed_ev = threading.Event()
		errors: list[tuple[str, BaseException]] = []

		def _renew_e1_after_discovery() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(discovered.wait(timeout=15))
				# Renew e1 before its lease expires (at t0 + 5s -> extends lease_expires_at to t0 + 125s > t_exp)
				renew_res = renew_stage2_batch_lease(
					worker_id=w1,
					claim_token=b1.claim_token,
					event_fences={e1: b1.events[0].fence_version},
					lease_ttl_seconds=120,
					now=t0 + timedelta(seconds=5),
				)
				self.assertEqual(renew_res.renewed_fences, {e1: 2})
				renewed_ev.set()
			except BaseException as exc:
				renewed_ev.set()
				errors.append(("renewer", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t_ren = threading.Thread(target=_renew_e1_after_discovery)
		t_ren.start()

		real_fetch = _fetch_expired_stage2_lease_page_in_tx

		def _fetch_then_wait_for_renewal(*args, **kwargs):
			names = real_fetch(*args, **kwargs)
			if not discovered.is_set():
				self.assertEqual(names, [e1, e2])
				discovered.set()
				self.assertTrue(renewed_ev.wait(timeout=15))
			return names

		with patch("jk_sync.sync.stage2._fetch_expired_stage2_lease_page_in_tx", side_effect=_fetch_then_wait_for_renewal):
			rec = recover_expired_stage2_inbox_leases(now=t_exp, max_retries=5, branch_ids=[br])
		t_ren.join(timeout=30)

		self.assertEqual(errors, [], f"Concurrent renewal errors: {errors}")
		# Live PK revalidation MUST skip newly renewed e1 and recover ONLY e2!
		self.assertEqual([r["event_id"] for r in rec], [e2])
		self.assertEqual(rec[0]["new_fence_version"], 2)

		frappe.db.rollback()
		row_e1 = frappe.db.get_value(
			"Branch Sync Inbox", e1, ["status", "locked_by", "fence_version", "lease_expires_at"], as_dict=True
		)
		self.assertEqual(row_e1["status"], "STAGE2_PROCESSING")
		self.assertEqual(row_e1["locked_by"], w1)
		self.assertEqual(int(row_e1["fence_version"]), 2)
		self.assertEqual(row_e1["lease_expires_at"], t0 + timedelta(seconds=125))

		# Stale worker w1 attempting to complete recovered e2 MUST raise FencingLostError!
		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
				fenced_update_claimed_event_in_tx(
					e2,
					worker_id=w1,
					claim_token=b1.claim_token,
					expected_fence_version=1,
					updates={"status": "STAGE2_DONE"},
					now=t_exp + timedelta(seconds=1),
				)
		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e2, "status"), "STAGE2_RETRY_WAIT")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", e2, "fence_version")), 2)
		release_stage2_worker_lease(w1, b1.claim_token)

	# ------------------------------------------------------------------
	# Test 22 (Phase D Cases 6, 7, 8, 9): Exact expiry boundary, non-expired, NULL lease, branch filter
	# ------------------------------------------------------------------
	def test_22_phase_d_expiry_boundaries_null_lease_and_branch_filtering(self) -> None:
		t_check = datetime(2026, 12, 4, 14, 30, 0)
		br1 = self._register_branch("PHD_T22_B1")
		br2 = self._register_branch("PHD_T22_B2")

		e_old = self._insert_inbox_event(
			branch_id=br1, branch_seq_id=1, status="STAGE2_PROCESSING", event_id=f"P22E-{self._run_tag}-BND-1"
		)
		e_exact = self._insert_inbox_event(
			branch_id=br1, branch_seq_id=2, status="STAGE2_PROCESSING", event_id=f"P22E-{self._run_tag}-BND-2"
		)
		e_future = self._insert_inbox_event(
			branch_id=br1, branch_seq_id=3, status="STAGE2_PROCESSING", event_id=f"P22E-{self._run_tag}-BND-3"
		)
		e_null = self._insert_inbox_event(
			branch_id=br1, branch_seq_id=4, status="STAGE2_PROCESSING", event_id=f"P22E-{self._run_tag}-BND-4"
		)
		e_b2 = self._insert_inbox_event(
			branch_id=br2, branch_seq_id=1, status="STAGE2_PROCESSING", event_id=f"P22E-{self._run_tag}-BND-5"
		)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Inbox` SET `locked_by`='W', `claim_token`='T', `lease_expires_at`=%s, `fence_version`=1 WHERE `name`=%s",
			(t_check - timedelta(seconds=10), e_old),
		)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Inbox` SET `locked_by`='W', `claim_token`='T', `lease_expires_at`=%s, `fence_version`=1 WHERE `name`=%s",
			(t_check, e_exact),
		)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Inbox` SET `locked_by`='W', `claim_token`='T', `lease_expires_at`=%s, `fence_version`=1 WHERE `name`=%s",
			(t_check + timedelta(microseconds=1), e_future),
		)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Inbox` SET `locked_by`='W', `claim_token`='T', `lease_expires_at`=NULL, `fence_version`=1 WHERE `name`=%s",
			(e_null,),
		)
		frappe.db.sql(
			"UPDATE `tabBranch Sync Inbox` SET `locked_by`='W', `claim_token`='T', `lease_expires_at`=%s, `fence_version`=1 WHERE `name`=%s",
			(t_check - timedelta(seconds=5), e_b2),
		)
		frappe.db.commit()

		# Branch-filtered recovery on br1 recovers strictly [e_old, e_exact] in ascending PK order
		rec_b1 = recover_expired_stage2_inbox_leases(now=t_check, max_retries=5, branch_ids=[br1])
		self.assertEqual([r["event_id"] for r in rec_b1], [e_old, e_exact])

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_old, "status"), "STAGE2_RETRY_WAIT")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_exact, "status"), "STAGE2_RETRY_WAIT")
		# Non-expired (t_check + 1us), NULL lease, and other-branch rows MUST remain untouched!
		for untouched in (e_future, e_null, e_b2):
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", untouched, "status"), "STAGE2_PROCESSING")
			self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", untouched, "fence_version")), 1)

		# Recover br2 explicitly
		rec_b2 = recover_expired_stage2_inbox_leases(now=t_check, max_retries=5, branch_ids=[br2])
		self.assertEqual([r["event_id"] for r in rec_b2], [e_b2])
		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_b2, "status"), "STAGE2_RETRY_WAIT")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", e_b2, "fence_version")), 2)

	# ------------------------------------------------------------------
	# Test 23 (Phase D Cases 10, 11, 12): Multi-page keyset pagination, locked leading rows, scan cap
	# ------------------------------------------------------------------
	def test_23_phase_d_multipage_keyset_pagination_locked_leading_and_scan_cap(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 14, 40, 0)
		t_exp = t0 + timedelta(seconds=20)

		br = self._register_branch("PHD_T23")
		eids = [
			self._insert_inbox_event(branch_id=br, branch_seq_id=i, event_id=f"P22E-{self._run_tag}-PG-{i:02d}")
			for i in range(1, 9)
		]
		frappe.db.commit()

		w0 = self._new_worker_id("PHD_T23_W0")
		b0 = claim_next_stage2_batch(
			worker_id=w0, batch_size=10, lease_ttl_seconds=10, now=t0, branch_ids=[br]
		)
		self.assertIsNotNone(b0)
		self.assertEqual(len(b0.events), 8)
		release_stage2_worker_lease(w0, b0.claim_token)

		# Subcase A: Lock leading 3 rows (eids[0..2]); with page_size=2 and limit=3, recovery MUST
		# paginate across Pages 1 -> 2 -> 3 without starvation and recover exact [eids[3], eids[4], eids[5]]!
		def _lock_rows_thread(targets: list[str], ev_locked: threading.Event, ev_release: threading.Event, err_out: list):
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					for eid in sorted(targets):
						frappe.db.sql("SELECT `name` FROM `tabBranch Sync Inbox` WHERE `name` = %s FOR UPDATE", (eid,))
					ev_locked.set()
					self.assertTrue(ev_release.wait(timeout=15))
			except BaseException as exc:
				ev_locked.set()
				err_out.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		locked_a = threading.Event()
		release_a = threading.Event()
		err_a: list[BaseException] = []
		ta = threading.Thread(target=_lock_rows_thread, args=(eids[:3], locked_a, release_a, err_a))
		ta.start()
		self.assertTrue(locked_a.wait(timeout=15))

		seen_sql: list[str] = []
		real_sql = frappe.local.db.sql

		def _spy_sql(*args, **kwargs):
			q = args[0] if args else kwargs.get("query", "")
			if isinstance(q, str) and "`tabBranch Sync Inbox`" in q:
				seen_sql.append(" ".join(q.split()))
			return real_sql(*args, **kwargs)

		try:
			with patch("jk_sync.sync.stage2.STAGE2_RECOVERY_CANDIDATE_PAGE_SIZE", 2):
				with patch.object(frappe.local.db, "sql", side_effect=_spy_sql):
					rec_a = recover_expired_stage2_inbox_leases(now=t_exp, limit=3, branch_ids=[br])
		finally:
			release_a.set()
			ta.join(timeout=30)

		self.assertEqual(err_a, [])
		self.assertEqual([r["event_id"] for r in rec_a], eids[3:6])
		# Confirm zero OFFSET and keyset `name > %s` cursor used on pages 2+
		keyset_queries = [q for q in seen_sql if "AND `name` > %s" in q]
		self.assertGreaterEqual(len(keyset_queries), 2)
		for q in seen_sql:
			self.assertNotIn("OFFSET", q)

		# Subcase B: Max scan-page cap returns partial results cleanly without error.
		# Remaining expired rows in ascending PK order: [eids[0], eids[1], eids[2], eids[6], eids[7]].
		# Lock [eids[1], eids[2], eids[6]] -> Page 1=[eids[0](free), eids[1](locked)], Page 2=[eids[2](locked), eids[6](locked)], Page 3=[eids[7](free)].
		# With page_size=2, max_scan_pages=2, limit=3 -> returns partial [eids[0]] cleanly!
		locked_b = threading.Event()
		release_b = threading.Event()
		err_b: list[BaseException] = []
		tb = threading.Thread(
			target=_lock_rows_thread,
			args=([eids[1], eids[2], eids[6]], locked_b, release_b, err_b),
		)
		tb.start()
		self.assertTrue(locked_b.wait(timeout=15))

		try:
			with patch("jk_sync.sync.stage2.STAGE2_RECOVERY_CANDIDATE_PAGE_SIZE", 2):
				with patch("jk_sync.sync.stage2.STAGE2_RECOVERY_MAX_SCAN_PAGES", 2):
					rec_partial = recover_expired_stage2_inbox_leases(now=t_exp, limit=3, branch_ids=[br])
		finally:
			release_b.set()
			tb.join(timeout=30)

		self.assertEqual(err_b, [])
		self.assertEqual([r["event_id"] for r in rec_partial], [eids[0]])

		# Subcase C: Scan cap reached with 0 unlocked candidates returns [] cleanly
		locked_c = threading.Event()
		release_c = threading.Event()
		err_c: list[BaseException] = []
		tc = threading.Thread(
			target=_lock_rows_thread,
			args=([eids[1], eids[2]], locked_c, release_c, err_c),
		)
		tc.start()
		self.assertTrue(locked_c.wait(timeout=15))

		try:
			with patch("jk_sync.sync.stage2.STAGE2_RECOVERY_CANDIDATE_PAGE_SIZE", 2):
				with patch("jk_sync.sync.stage2.STAGE2_RECOVERY_MAX_SCAN_PAGES", 1):
					rec_empty = recover_expired_stage2_inbox_leases(now=t_exp, limit=3, branch_ids=[br])
		finally:
			release_c.set()
			tc.join(timeout=30)

		self.assertEqual(err_c, [])
		self.assertEqual(rec_empty, [])

		# Final drain recovers all remaining [eids[1], eids[2], eids[6], eids[7]] cleanly
		rec_final = recover_expired_stage2_inbox_leases(now=t_exp, limit=10, branch_ids=[br])
		self.assertEqual([r["event_id"] for r in rec_final], [eids[1], eids[2], eids[6], eids[7]])

	# ------------------------------------------------------------------
	# Test 24 (Phase D Case 13): L7/L10 failure rolls back L3 atomically & enforces L3 -> L7 (doc_key ASC) -> L10
	# ------------------------------------------------------------------
	def test_24_phase_d_l7_l10_failure_rolls_back_l3_and_preserves_doc_key_order(self) -> None:
		t0 = datetime(2026, 12, 4, 14, 50, 0)
		t_exp = t0 + timedelta(seconds=20)
		br = self._register_branch("PHD_T24")

		# Create 2 retry-exhausted expired events whose L7 doc_keys sort in reverse of event_id order
		# ("POS Closing Entry::..." < "POS Opening Entry::...")
		e1 = self._insert_inbox_event(
			branch_id=br,
			branch_seq_id=1,
			event_type="POS Opening Entry",
			retry_count=4,
			event_id=f"P22E-{self._run_tag}-RB-1",
		)
		e2 = self._insert_inbox_event(
			branch_id=br,
			branch_seq_id=2,
			event_type="POS Closing Entry",
			retry_count=4,
			event_id=f"P22E-{self._run_tag}-RB-2",
		)
		frappe.db.commit()

		w0 = self._new_worker_id("PHD_T24_W0")
		b0 = claim_next_stage2_batch(
			worker_id=w0, batch_size=5, lease_ttl_seconds=10, now=t0, branch_ids=[br]
		)
		self.assertIsNotNone(b0)
		self.assertEqual(len(b0.events), 2)
		release_stage2_worker_lease(w0, b0.claim_token)

		# Subcase A: Inject failure on 2nd mark_anchor_dead_letter_in_tx -> ALL L3, L7, L10 changes roll back!
		from jk_sync.sync.dependencies import mark_anchor_dead_letter_in_tx as real_mark_dlq

		call_cnt = {"n": 0}

		def _fail_second_l7(*args, **kwargs):
			call_cnt["n"] += 1
			if call_cnt["n"] == 2:
				raise RuntimeError("Injected Phase 2 L7/L10 failure")
			return real_mark_dlq(*args, **kwargs)

		with patch("jk_sync.sync.dependencies.mark_anchor_dead_letter_in_tx", side_effect=_fail_second_l7):
			with self.assertRaises(RuntimeError):
				recover_expired_stage2_inbox_leases(now=t_exp, max_retries=5, branch_ids=[br])

		frappe.db.rollback()
		for eid in (e1, e2):
			row = frappe.db.get_value(
				"Branch Sync Inbox", eid, ["status", "fence_version", "retry_count"], as_dict=True
			)
			self.assertEqual(row["status"], "STAGE2_PROCESSING")
			self.assertEqual(int(row["fence_version"]), 1)
			self.assertEqual(int(row["retry_count"]), 4)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` LIKE %s", (f"%{br}%",))[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` LIKE %s", (f"{br}%",))[0][0],
			0,
		)

		# Subcase B: Clean recovery verifies strict L3 -> L7 (doc_key ASC) -> L10 ordering!
		phases: list[tuple[str, str]] = []
		real_sql = frappe.local.db.sql

		def _trace_phases(*args, **kwargs):
			q = args[0] if args else kwargs.get("query", "")
			vals = args[1] if len(args) > 1 else kwargs.get("values")
			if isinstance(q, str):
				qn = " ".join(q.split())
				if qn.startswith("UPDATE `tabBranch Sync Inbox`"):
					phases.append(("L3_UPDATE", str(vals[6]) if vals else ""))
				elif "FROM `jk_sync_dep_anchor`" in qn and "FOR UPDATE" in qn and vals:
					phases.append(("L7_LOCK", str(vals[0])))
				elif "jk_sync_dlq_propagation" in qn and (qn.startswith("SELECT ") or qn.startswith("INSERT ")):
					phases.append(("L10", qn.split()[0]))
			return real_sql(*args, **kwargs)

		with patch.object(frappe.local.db, "sql", side_effect=_trace_phases):
			rec = recover_expired_stage2_inbox_leases(now=t_exp, max_retries=5, branch_ids=[br])

		self.assertEqual([r["event_id"] for r in rec], [e1, e2])
		self.assertTrue(all(r["new_status"] == "DEAD_LETTER" for r in rec))
		self.assertTrue(all(r["dlq_propagation_enqueued"] for r in rec))

		# Verify L3 updates precede ALL L7 pre-locks, and the 2 initial L7 pre-locks are in canonical doc_key ASC order
		# strictly before any L10 query!
		l3_idxs = [i for i, (p, _) in enumerate(phases) if p == "L3_UPDATE"]
		l7_locks = [(i, k) for i, (p, k) in enumerate(phases) if p == "L7_LOCK"]
		l10_idxs = [i for i, (p, _) in enumerate(phases) if p == "L10"]

		self.assertEqual(len(l3_idxs), 2)
		self.assertGreaterEqual(len(l7_locks), 2)
		self.assertGreaterEqual(len(l10_idxs), 2)
		self.assertLess(max(l3_idxs), l7_locks[0][0])
		# First two L7_LOCK entries are the Phase 2 pre-locks (before mark_anchor_dead_letter_in_tx re-locks first key)
		pre_l10_l7_keys = [k for i, k in l7_locks if i < min(l10_idxs)]
		expected_doc_keys = sorted([f"POS Opening Entry::{br}-DOC-1", f"POS Closing Entry::{br}-DOC-2"])
		self.assertEqual(pre_l10_l7_keys[:2], expected_doc_keys)

	# ------------------------------------------------------------------
	# Test 25 (Phase E U04): Hardened fenced_update_claimed_event_in_tx (USE INDEX PRIMARY)
	# does not block concurrent Stage 1 INSERT or A2 claim while transaction is OPEN
	# ------------------------------------------------------------------
	def test_25_phase_e_u04_fenced_update_does_not_block_stage1_insert_or_a2_claim(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 15, 0, 0)
		t_work = t0 + timedelta(seconds=10)

		br = self._register_branch("PHE_U04")
		e_proc = self._insert_inbox_event(branch_id=br, branch_seq_id=1)
		e_ready = self._insert_inbox_event(branch_id=br, branch_seq_id=2)
		e_s1_new = f"P22E-{self._run_tag}-PHEU04-S1"
		self._event_ids.append(e_s1_new)
		frappe.db.commit()

		# Claim ONLY e_proc (1 active STAGE2_PROCESSING row — exact steady-state cardinality
		# where MariaDB 10.6.27 previously flipped U04 onto secondary index idx_inbox_retain!)
		w_proc = self._new_worker_id("PHE_U04_PROC")
		b_proc = claim_next_stage2_batch(
			worker_id=w_proc,
			batch_size=1,
			lease_ttl_seconds=60,
			now=t0,
			branch_ids=[br],
		)
		self.assertIsNotNone(b_proc)
		self.assertEqual([e.event_id for e in b_proc.events], [e_proc])
		claimed_ev = b_proc.events[0]
		self.assertEqual(claimed_ev.fence_version, 1)

		u04_tx_open = threading.Event()
		s1_done = threading.Event()
		claim_done = threading.Event()
		captured_u04_sql: list[str] = []
		new_fence_holder: list[int] = []
		claim_holder: list[object] = []
		errors: list[tuple[str, BaseException]] = []

		w_claim = self._new_worker_id("PHE_U04_CLAIM")

		def _u04_tx_held_open() -> None:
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
							captured_u04_sql.append(q_norm)
					return res

				with patch.object(frappe.local.db, "sql", side_effect=_spy):
					with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
						lock_and_verify_claimed_event_in_tx(
							e_proc,
							worker_id=w_proc,
							claim_token=b_proc.claim_token,
							expected_fence_version=claimed_ev.fence_version,
							now=t_work,
						)
						new_fence = fenced_update_claimed_event_in_tx(
							e_proc,
							worker_id=w_proc,
							claim_token=b_proc.claim_token,
							expected_fence_version=claimed_ev.fence_version,
							updates={"status": "STAGE2_DONE", "processed_at": t_work},
							now=t_work,
							clear_lease_fields=True,
						)
						new_fence_holder.append(new_fence)

						# Pause transaction IMMEDIATELY AFTER U04 executed and BEFORE commit!
						u04_tx_open.set()
						self.assertTrue(
							s1_done.wait(timeout=15),
							"Stage 1 INSERT blocked while U04 tx was open -> secondary-index gap lock detected!",
						)
						self.assertTrue(
							claim_done.wait(timeout=15),
							"A2 claim blocked while U04 tx was open -> secondary-index gap lock detected!",
						)
			except BaseException as exc:
				u04_tx_open.set()
				errors.append(("u04_tx", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _stage1_insert_while_u04_open() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(u04_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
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
							%s, 'POS Invoice', %s, 'Administrator',
							20, 0, 0,
							0, 0, NULL,
							0, 1, 0, 0,
							'{"doc":{"name":"phe_u04_s1"}}'
						)
						""",
						(e_s1_new, t_work, t_work, e_s1_new, br, f"hash-{e_s1_new}", f"{br}-DOC-3"),
					)
				s1_done.set()
			except BaseException as exc:
				s1_done.set()
				errors.append(("stage1_insert", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _a2_claim_while_u04_open() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(u04_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				b = claim_next_stage2_batch(
					worker_id=w_claim,
					batch_size=1,
					lease_ttl_seconds=60,
					now=t_work,
					purge_expired_leases=False,
					branch_ids=[br],
				)
				claim_holder.append(b)
				claim_done.set()
			except BaseException as exc:
				claim_done.set()
				errors.append(("a2_claim", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t_u04 = threading.Thread(target=_u04_tx_held_open)
		t_s1 = threading.Thread(target=_stage1_insert_while_u04_open)
		t_cl = threading.Thread(target=_a2_claim_while_u04_open)
		t_u04.start()
		t_s1.start()
		t_cl.start()
		t_u04.join(timeout=30)
		t_s1.join(timeout=30)
		t_cl.join(timeout=30)

		self.assertEqual(errors, [], f"Concurrent open-U04 errors: {errors}")
		self.assertEqual(new_fence_holder, [2])
		self.assertEqual(len(claim_holder), 1)
		b_claim = claim_holder[0]
		self.assertIsNotNone(b_claim)
		self.assertEqual([e.event_id for e in b_claim.events], [e_ready])

		# Cleanly release both worker leases
		release_stage2_worker_lease(w_proc, b_proc.claim_token)
		release_stage2_worker_lease(w_claim, b_claim.claim_token)

		# SQL verification: U04 used USE INDEX (PRIMARY) and preserved every fencing predicate
		self.assertEqual(len(captured_u04_sql), 1)
		u04_q = captured_u04_sql[0]
		self.assertIn("UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)", u04_q)
		self.assertIn("WHERE `name` = %s", u04_q)
		self.assertIn("AND `status` = 'STAGE2_PROCESSING'", u04_q)
		self.assertIn("AND `locked_by` = %s", u04_q)
		self.assertIn("AND `claim_token` = %s", u04_q)
		self.assertIn("AND `fence_version` = %s", u04_q)
		self.assertIn("AND `lease_expires_at` > %s", u04_q)

		# Verify committed Inbox states & monotonic fence versions
		frappe.db.rollback()
		row_proc = frappe.db.get_value(
			"Branch Sync Inbox",
			e_proc,
			["status", "fence_version", "locked_by", "claim_token", "locked_at", "lease_expires_at", "processed_at"],
			as_dict=True,
		)
		self.assertEqual(row_proc["status"], "STAGE2_DONE")
		self.assertEqual(int(row_proc["fence_version"]), 2)
		self.assertIsNone(row_proc["locked_by"])
		self.assertIsNone(row_proc["claim_token"])
		self.assertIsNone(row_proc["locked_at"])
		self.assertIsNone(row_proc["lease_expires_at"])
		self.assertEqual(row_proc["processed_at"], t_work)

		row_ready = frappe.db.get_value(
			"Branch Sync Inbox",
			e_ready,
			["status", "fence_version", "locked_by", "claim_token"],
			as_dict=True,
		)
		self.assertEqual(row_ready["status"], "STAGE2_PROCESSING")
		self.assertEqual(int(row_ready["fence_version"]), 1)
		self.assertEqual(row_ready["locked_by"], w_claim)
		self.assertEqual(row_ready["claim_token"], b_claim.claim_token)

		row_s1 = frappe.db.get_value(
			"Branch Sync Inbox",
			e_s1_new,
			["status", "branch_id", "branch_seq_id", "fence_version"],
			as_dict=True,
		)
		self.assertEqual(row_s1["status"], "RECEIVED")
		self.assertEqual(row_s1["branch_id"], br)
		self.assertEqual(int(row_s1["branch_seq_id"]), 3)
		self.assertEqual(int(row_s1["fence_version"]), 0)

	# ------------------------------------------------------------------
	# Test 26 (Phase F Part B — U03): Hardened Stage 2 claim UPDATE (USE INDEX PRIMARY)
	# on a brand-new single-row branch does not flip to uq_inbox_branch_seq or block Stage 1 INSERT
	# ------------------------------------------------------------------
	def test_26_phase_f_u03_claim_on_single_row_branch_does_not_block_stage1_insert(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 5, 1, 20, 0)

		# Brand-new branch with exactly 1 Inbox row (low-cardinality trigger for uq_inbox_branch_seq)
		br = self._register_branch("PHF_U03_1ROW")
		e1 = self._insert_inbox_event(branch_id=br, branch_seq_id=1)
		e2_s1 = f"P22E-{self._run_tag}-PHFU03-S1"
		self._event_ids.append(e2_s1)
		frappe.db.commit()

		u03_tx_open = threading.Event()
		s1_done = threading.Event()
		captured_u03_sql: list[str] = []
		claim_holder: list[object] = []
		s1_committed_at: list[float] = []
		u03_committed_at: list[float] = []
		errors: list[tuple[str, BaseException]] = []

		w_claim = self._new_worker_id("PHF_U03_W1")

		def _conn1_claim_held_open() -> None:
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
							captured_u03_sql.append(q_norm)
							u03_tx_open.set()
							self.assertTrue(
								s1_done.wait(timeout=15),
								"Stage 1 INSERT on same new branch blocked while U03 claim tx was open!",
							)
					return res

				with patch.object(frappe.local.db, "sql", side_effect=_spy):
					b = claim_next_stage2_batch(
						worker_id=w_claim,
						batch_size=1,
						lease_ttl_seconds=60,
						now=t0,
						purge_expired_leases=False,
						branch_ids=[br],
					)
				u03_committed_at.append(time.monotonic())
				claim_holder.append(b)
			except BaseException as exc:
				u03_tx_open.set()
				errors.append(("conn1_u03", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _conn2_stage1_insert_same_branch() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(u03_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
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
							%s, %s, 2, 'POS Invoice', 'RECEIVED',
							%s, 'POS Invoice', %s, 'Administrator',
							20, 0, 0,
							0, 0, NULL,
							0, 1, 0, 0,
							'{"doc":{"name":"phf_u03_s1"}}'
						)
						""",
						(e2_s1, t0, t0, e2_s1, br, f"hash-{e2_s1}", f"{br}-DOC-2"),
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

		t1 = threading.Thread(target=_conn1_claim_held_open)
		t2 = threading.Thread(target=_conn2_stage1_insert_same_branch)
		t1.start()
		t2.start()
		t1.join(timeout=30)
		t2.join(timeout=30)

		if claim_holder and claim_holder[0] is not None:
			release_stage2_worker_lease(w_claim, claim_holder[0].claim_token)

		self.assertEqual(errors, [], f"Concurrent open-U03 errors: {errors}")
		self.assertEqual(len(claim_holder), 1)
		self.assertIsNotNone(claim_holder[0])
		self.assertEqual([e.event_id for e in claim_holder[0].events], [e1])
		self.assertLess(s1_committed_at[0], u03_committed_at[0])

		self.assertEqual(len(captured_u03_sql), 1)
		u03_q = captured_u03_sql[0]
		self.assertIn("UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)", u03_q)
		self.assertIn("WHERE `name` = %s", u03_q)
		self.assertIn("AND `branch_id` = %s", u03_q)
		self.assertIn("AND `status` IN ('RECEIVED', 'STAGE2_RETRY_WAIT')", u03_q)
		self.assertIn("AND `unmet_stage2_deps` = 0", u03_q)
		self.assertIn("AND `fence_version` = %s", u03_q)

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e1, "status"), "STAGE2_PROCESSING")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", e1, "fence_version")), 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e2_s1, "status"), "RECEIVED")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", e2_s1, "branch_seq_id")), 2)
