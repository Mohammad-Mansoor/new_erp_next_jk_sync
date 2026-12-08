"""Phase 2.2 (Step 3) tests: Stage 2 dependency evaluation, deferral, L7/L8 anchor satisfaction,
L9 bounded recomputation drain, L10 cycle-safe dead-letter propagation, concurrency, fencing,
and atomic rollback.

All tests target `development.localhost` exclusively without modifying `Branch Sync Config`
(`is_cloud=0`, `sync_v2_enabled=0`) or any of the 32 existing legacy Inbox rows.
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
from jk_sync.db.tx import (
	FencingLostError,
	STAGE2_TIMEOUTS,
	SyncTransactionBrokenError,
	strict_sync_transaction,
)
from jk_sync.sync.dependencies import (
	_enqueue_dlq_propagation_in_tx,
	_lock_stage2_l7_anchors_in_tx,
	complete_claimed_event_and_satisfy_anchor,
	drain_dependency_recompute_batch,
	evaluate_claimed_event_dependencies_in_tx,
	make_anchor_doc_key,
	mark_anchor_dead_letter_in_tx,
	mark_claimed_event_dead_letter_and_enqueue_propagation,
	process_dlq_propagation_batch,
	register_missing_dependency_and_defer,
	reopen_dead_letter_event_and_enqueue_unblock,
	satisfy_anchor_in_tx,
)
from jk_sync.sync.stage2 import (
	claim_next_stage2_batch,
	fenced_update_claimed_event_in_tx,
	make_stage2_worker_id,
	recover_expired_stage2_inbox_leases,
	release_stage2_worker_lease,
)
from jk_sync.sync.stage2_worker import (
	DISPOSITION_RETRYABLE,
	classify_stage2_failure,
	handle_claimed_stage2_event_failure,
)


class TestPhase22Stage2Dependencies(FrappeTestCase):
	"""Real-MariaDB verification of Phase 2.2 Step 3 and Roadmap A1 Stage 2 dependency locking."""

	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.db.rollback()

		self._run_tag = uuid.uuid4().hex[:8].upper()
		self._branches: list[str] = []
		self._event_ids: list[str] = []
		self._anchor_keys: list[str] = []
		self._dlq_roots: list[tuple[str, str]] = []
		self._worker_ids: list[str] = []

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
			frappe.db.connect()
		else:
			frappe.db.rollback()

		if self._dlq_roots:
			for dt, dn in self._dlq_roots:
				frappe.db.sql(
					"DELETE FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = %s AND `root_docname` = %s",
					(dt, dn),
				)
		frappe.db.sql(
			"DELETE FROM `jk_sync_dlq_propagation` WHERE `root_docname` LIKE %s",
			(f"%{self._run_tag}%",),
		)

		if self._event_ids:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` IN %s",
				(tuple(self._event_ids),),
			)
			frappe.db.sql(
				"DELETE FROM `jk_sync_dependency` WHERE `event_id` IN %s",
				(tuple(self._event_ids),),
			)
			frappe.db.sql(
				"DELETE FROM `tabBranch Sync Inbox` WHERE `name` IN %s",
				(tuple(self._event_ids),),
			)

		if self._branches:
			frappe.db.sql(
				"DELETE FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` IN %s",
				(tuple(self._branches),),
			)
			frappe.db.sql(
				"DELETE FROM `jk_sync_dependency` WHERE `branch_id` IN %s",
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

		if self._worker_ids:
			frappe.db.sql(
				"DELETE FROM `jk_sync_stage2_worker_lease` WHERE `worker_id` IN %s",
				(tuple(self._worker_ids),),
			)

		if self._anchor_keys:
			frappe.db.sql(
				"DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` IN %s",
				(tuple(self._anchor_keys),),
			)
		frappe.db.sql(
			"DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` LIKE %s",
			(f"%{self._run_tag}%",),
		)

		# Ensure singleton DLQ runner lock is left cleanly unlocked
		frappe.db.sql(
			"UPDATE `jk_sync_dlq_runner_lock` SET `locked_by` = NULL, `claim_token` = NULL, `lease_expires_at` = NULL WHERE `id` = 1"
		)

		frappe.db.commit()

		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0)
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0)

	def _register_branch(self, label: str) -> str:
		br = f"P22S3_{self._run_tag}_{label}"
		self._branches.append(br)
		now = frappe.utils.now_datetime()
		frappe.db.sql(
			"INSERT INTO `jk_sync_branch_fairness` (`branch_id`, `last_dispatched_at`, `updated_at`) VALUES (%s, %s, %s)",
			(br, EPOCH_TIMESTAMP, now),
		)
		return br

	def _new_worker_id(self, label: str) -> str:
		wid = make_stage2_worker_id(f"P22S3-{self._run_tag}-{label}")
		self._worker_ids.append(wid)
		return wid

	def _insert_event(
		self,
		*,
		branch_id: str,
		branch_seq_id: int,
		event_type: str = "POS Invoice",
		source_doctype: str = "POS Invoice",
		source_docname: str | None = None,
		status: str = "RECEIVED",
		stage2_priority: int = 20,
		unmet_stage2_deps: int = 0,
		unmet_stage3_deps: int = 0,
		event_id: str | None = None,
	) -> tuple[str, str]:
		eid = event_id or f"P22S3E-{self._run_tag}-{uuid.uuid4().hex[:10]}"
		dname = source_docname or f"{branch_id}-{source_doctype.replace(' ', '')}-{branch_seq_id}"
		self._event_ids.append(eid)
		self._anchor_keys.append(make_anchor_doc_key(source_doctype, dname))
		self._dlq_roots.append((source_doctype, dname))
		now = frappe.utils.now_datetime()
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox` (
				`name`, `creation`, `modified`, `modified_by`, `owner`, `docstatus`, `idx`,
				`event_id`, `branch_id`, `branch_seq_id`, `event_type`, `status`,
				`payload_hash`, `source_doctype`, `source_docname`, `owner_user`,
				`stage2_priority`, `unmet_stage2_deps`, `unmet_stage3_deps`,
				`fence_version`, `retry_count`,
				`warehouses_verified`, `migrated_v2`, `awaiting_legacy_payload`, `legacy_hash_missing`,
				`payload`
			)
			VALUES (
				%s, %s, %s, 'Administrator', 'Administrator', 0, 0,
				%s, %s, %s, %s, %s,
				%s, %s, %s, 'Administrator',
				%s, %s, %s,
				0, 0,
				0, 1, 0, 0,
				'{"doc":{"name":"placeholder"}}'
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
				source_doctype,
				dname,
				stage2_priority,
				unmet_stage2_deps,
				unmet_stage3_deps,
			),
		)
		return eid, dname

	def _add_dep(
		self,
		*,
		event_id: str,
		branch_id: str,
		depends_on_doctype: str,
		depends_on_name: str,
		required_stage: str = "STAGE2",
		applies_to_stage: str = "STAGE2",
		is_satisfied: int = 0,
	) -> None:
		now = frappe.utils.now_datetime()
		self._anchor_keys.append(make_anchor_doc_key(depends_on_doctype, depends_on_name))
		self._dlq_roots.append((depends_on_doctype, depends_on_name))
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dependency` (
				`event_id`, `branch_id`, `depends_on_doctype`, `depends_on_name`,
				`required_stage`, `applies_to_stage`, `is_satisfied`, `satisfied_at`, `created_at`
			)
			VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
			""",
			(
				event_id,
				branch_id,
				depends_on_doctype,
				depends_on_name,
				required_stage,
				applies_to_stage,
				is_satisfied,
				now if is_satisfied else None,
				now,
			),
		)

	# ------------------------------------------------------------------
	# Test 1: Event with all dependencies satisfied becomes eligible
	# ------------------------------------------------------------------
	def test_01_all_dependencies_satisfied_makes_event_eligible(self) -> None:
		br = self._register_branch("T01")
		open_eid, open_name = self._insert_event(
			branch_id=br, branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry", stage2_priority=10
		)
		inv_eid, _ = self._insert_event(
			branch_id=br, branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice", unmet_stage2_deps=1
		)
		self._add_dep(
			event_id=inv_eid,
			branch_id=br,
			depends_on_doctype="POS Opening Entry",
			depends_on_name=open_name,
			required_stage="STAGE2",
			applies_to_stage="STAGE2",
		)
		frappe.db.commit()

		# Initially ONLY open_eid is claimable (inv_eid has unmet_stage2_deps=1)
		wid = self._new_worker_id("T01")
		b1 = claim_next_stage2_batch(worker_id=wid, batch_size=10, branch_ids=[br])
		self.assertIsNotNone(b1)
		self.assertEqual([e.event_id for e in b1.events], [open_eid])

		# Complete opening & satisfy anchor -> drain L9 -> inv_eid becomes eligible!
		_, sat = complete_claimed_event_and_satisfy_anchor(
			open_eid,
			worker_id=wid,
			claim_token=b1.claim_token,
			expected_fence_version=b1.events[0].fence_version,
			target_status="PROCESSED",
		)
		release_stage2_worker_lease(wid, b1.claim_token)
		self.assertIsNotNone(sat)
		self.assertEqual(sat.flipped_dependency_rows, 1)
		self.assertEqual(sat.enqueued_recompute_events, (inv_eid,))

		drain_res = drain_dependency_recompute_batch(limit=10, event_ids_filter=[inv_eid])
		self.assertEqual(drain_res.processed_events, (inv_eid,))
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", inv_eid, "unmet_stage2_deps"), 0)

		# Claim inv_eid and verify evaluate_claimed_event_dependencies_in_tx -> READY
		b2 = claim_next_stage2_batch(worker_id=wid, batch_size=10, branch_ids=[br])
		self.assertIsNotNone(b2)
		self.assertEqual([e.event_id for e in b2.events], [inv_eid])

		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			ev_res = evaluate_claimed_event_dependencies_in_tx(
				inv_eid,
				worker_id=wid,
				claim_token=b2.claim_token,
				expected_fence_version=b2.events[0].fence_version,
			)
		self.assertEqual(ev_res.outcome, "READY")
		self.assertEqual(ev_res.unmet_stage2_deps, 0)
		self.assertEqual(ev_res.new_inbox_status, "STAGE2_PROCESSING")
		release_stage2_worker_lease(wid, b2.claim_token)

	# ------------------------------------------------------------------
	# Test 2: Event with one unmet dependency remains deferred (no busy spin)
	# ------------------------------------------------------------------
	def test_02_one_unmet_dependency_remains_deferred_without_spin(self) -> None:
		br = self._register_branch("T02")
		# Simulate an event whose counter drifted to 0 despite having 1 unmet dep in L8
		inv_eid, _ = self._insert_event(
			branch_id=br, branch_seq_id=1, unmet_stage2_deps=0
		)
		self._add_dep(
			event_id=inv_eid,
			branch_id=br,
			depends_on_doctype="POS Opening Entry",
			depends_on_name=f"{br}-MISSING-POE",
		)
		frappe.db.commit()

		wid = self._new_worker_id("T02")
		b1 = claim_next_stage2_batch(worker_id=wid, batch_size=5, branch_ids=[br])
		self.assertIsNotNone(b1)
		self.assertEqual([e.event_id for e in b1.events], [inv_eid])

		# Evaluation detects unmet dep, defers safely to RECEIVED with unmet_stage2_deps=1
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			ev_res = evaluate_claimed_event_dependencies_in_tx(
				inv_eid,
				worker_id=wid,
				claim_token=b1.claim_token,
				expected_fence_version=b1.events[0].fence_version,
			)
		release_stage2_worker_lease(wid, b1.claim_token)

		self.assertEqual(ev_res.outcome, "DEFERRED_UNMET")
		self.assertEqual(ev_res.unmet_stage2_deps, 1)
		self.assertEqual(ev_res.new_inbox_status, "RECEIVED")
		self.assertEqual(ev_res.new_fence_version, b1.events[0].fence_version + 1)

		# Repeated claim attempt MUST return None (zero spin while dependency unchanged!)
		b2 = claim_next_stage2_batch(worker_id=wid, batch_size=5, branch_ids=[br])
		self.assertIsNone(b2)

	# ------------------------------------------------------------------
	# Test 3: Satisfying final unmet dependency releases event
	# ------------------------------------------------------------------
	def test_03_satisfying_final_unmet_dependency_releases_event(self) -> None:
		br = self._register_branch("T03")
		open_eid, open_name = self._insert_event(
			branch_id=br, branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry", stage2_priority=10
		)
		orig_eid, orig_name = self._insert_event(
			branch_id=br, branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice", stage2_priority=20
		)
		# Return depends on BOTH opening (STAGE2) AND original invoice (STAGE2 for Stage 2, PROCESSED for Stage 3)
		ret_eid, _ = self._insert_event(
			branch_id=br, branch_seq_id=3, event_type="POS Invoice", source_doctype="POS Invoice",
			unmet_stage2_deps=2, unmet_stage3_deps=1,
		)
		self._add_dep(event_id=ret_eid, branch_id=br, depends_on_doctype="POS Opening Entry", depends_on_name=open_name, required_stage="STAGE2", applies_to_stage="STAGE2")
		self._add_dep(event_id=ret_eid, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=orig_name, required_stage="STAGE2", applies_to_stage="STAGE2")
		self._add_dep(event_id=ret_eid, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=orig_name, required_stage="PROCESSED", applies_to_stage="STAGE3")
		frappe.db.commit()

		wid = self._new_worker_id("T03")
		b1 = claim_next_stage2_batch(worker_id=wid, batch_size=10, branch_ids=[br])
		self.assertEqual([e.event_id for e in b1.events], [open_eid, orig_eid])

		# Satisfy ONLY dependency #1 (opening) -> ret_eid MUST still remain deferred (unmet_stage2_deps=1)!
		complete_claimed_event_and_satisfy_anchor(
			open_eid, worker_id=wid, claim_token=b1.claim_token, expected_fence_version=b1.events[0].fence_version, target_status="PROCESSED"
		)
		drain_dependency_recompute_batch(limit=10, event_ids_filter=[ret_eid])
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ret_eid, "unmet_stage2_deps"), 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ret_eid, "unmet_stage3_deps"), 1)
		self.assertIsNone(claim_next_stage2_batch(worker_id=self._new_worker_id("T03_CHK"), batch_size=5, branch_ids=[br]))

		# Satisfy final dependency #2 (orig_eid reaches STAGE2_DONE) -> ret_eid Stage 2 ready, Stage 3 still waiting!
		complete_claimed_event_and_satisfy_anchor(
			orig_eid, worker_id=wid, claim_token=b1.claim_token, expected_fence_version=b1.events[1].fence_version, target_status="STAGE2_DONE"
		)
		release_stage2_worker_lease(wid, b1.claim_token)
		drain_dependency_recompute_batch(limit=10, event_ids_filter=[ret_eid])
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ret_eid, "unmet_stage2_deps"), 0)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ret_eid, "unmet_stage3_deps"), 1)

		# Now ret_eid is cleanly claimed!
		b2 = claim_next_stage2_batch(worker_id=wid, batch_size=5, branch_ids=[br])
		self.assertIsNotNone(b2)
		self.assertEqual([e.event_id for e in b2.events], [ret_eid])
		release_stage2_worker_lease(wid, b2.claim_token)

	# ------------------------------------------------------------------
	# Test 4: Repeated anchor satisfaction is idempotent & branch-isolated
	# ------------------------------------------------------------------
	def test_04_repeated_anchor_satisfaction_idempotent_and_branch_isolated(self) -> None:
		br1 = self._register_branch("T04_B1")
		br2 = self._register_branch("T04_B2")
		shared_docname = f"SHARED-INV-{self._run_tag}"

		# Branch 2 owns an event for shared_docname; Branch 1 has a dependent referencing shared_docname
		b2_eid, _ = self._insert_event(
			branch_id=br2, branch_seq_id=1, source_doctype="POS Invoice", source_docname=shared_docname, status="PROCESSED"
		)
		b1_dep_eid, _ = self._insert_event(
			branch_id=br1, branch_seq_id=1, source_doctype="POS Invoice", unmet_stage2_deps=1
		)
		self._add_dep(
			event_id=b1_dep_eid,
			branch_id=br1,
			depends_on_doctype="POS Invoice",
			depends_on_name=shared_docname,
			required_stage="STAGE2",
			applies_to_stage="STAGE2",
		)
		frappe.db.commit()

		# Satisfying anchor as Branch 2 MUST NOT flip Branch 1's transactional dependency!
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			res_b2 = satisfy_anchor_in_tx("POS Invoice", shared_docname, branch_id=br2, stage="PROCESSED")
		self.assertEqual(res_b2.flipped_dependency_rows, 0)
		self.assertEqual(res_b2.enqueued_recompute_events, ())

		# Repeated satisfaction with STAGE2 MUST NOT downgrade processed=1 -> 0!
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			res_repeat = satisfy_anchor_in_tx("POS Invoice", shared_docname, branch_id=br2, stage="STAGE2")
		self.assertEqual(res_repeat.flipped_dependency_rows, 0)
		anchor_row = frappe.db.sql(
			"SELECT stage2_done, processed FROM `jk_sync_dep_anchor` WHERE doc_key = %s",
			(make_anchor_doc_key("POS Invoice", shared_docname),),
			as_dict=True,
		)[0]
		self.assertEqual(int(anchor_row["stage2_done"]), 1)
		self.assertEqual(int(anchor_row["processed"]), 1)

		# Even if b1_dep_eid is forcibly evaluated, cross-branch anchor from br2 MUST NOT satisfy br1!
		frappe.db.sql("UPDATE `tabBranch Sync Inbox` SET `unmet_stage2_deps` = 0 WHERE `name` = %s", (b1_dep_eid,))
		frappe.db.commit()
		wid = self._new_worker_id("T04")
		b_claim = claim_next_stage2_batch(worker_id=wid, batch_size=5, branch_ids=[br1])
		self.assertIsNotNone(b_claim)
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			ev_res = evaluate_claimed_event_dependencies_in_tx(
				b1_dep_eid,
				worker_id=wid,
				claim_token=b_claim.claim_token,
				expected_fence_version=b_claim.events[0].fence_version,
			)
		release_stage2_worker_lease(wid, b_claim.claim_token)
		self.assertEqual(ev_res.outcome, "DEFERRED_UNMET")
		self.assertEqual(ev_res.unmet_stage2_deps, 1)

		# Now satisfy under br1 (twice) -> 1st flips 1 row, 2nd is pure idempotent no-op!
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			res_b1_first = satisfy_anchor_in_tx("POS Invoice", shared_docname, branch_id=br1, stage="STAGE2")
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			res_b1_second = satisfy_anchor_in_tx("POS Invoice", shared_docname, branch_id=br1, stage="STAGE2")
		self.assertEqual(res_b1_first.flipped_dependency_rows, 1)
		self.assertEqual(res_b1_first.enqueued_recompute_events, (b1_dep_eid,))
		self.assertEqual(res_b1_second.flipped_dependency_rows, 0)
		self.assertEqual(res_b1_second.enqueued_recompute_events, ())

	# ------------------------------------------------------------------
	# Test 5: Missing anchor is never treated as satisfied (+ runtime deferral)
	# ------------------------------------------------------------------
	def test_05_missing_anchor_never_treated_as_satisfied(self) -> None:
		br = self._register_branch("T05")
		eid, _ = self._insert_event(branch_id=br, branch_seq_id=1, unmet_stage2_deps=0)
		frappe.db.commit()

		wid = self._new_worker_id("T05")
		batch = claim_next_stage2_batch(worker_id=wid, batch_size=5, branch_ids=[br])
		self.assertIsNotNone(batch)

		missing_opening = f"{br}-NEVER-CREATED-POE"
		self._anchor_keys.append(make_anchor_doc_key("POS Opening Entry", missing_opening))

		# Register runtime-discovered missing dependency -> MUST defer (not READY, not BLOCKED_BY_DEPENDENCY!)
		res = register_missing_dependency_and_defer(
			eid,
			worker_id=wid,
			claim_token=batch.claim_token,
			expected_fence_version=batch.events[0].fence_version,
			depends_on_doctype="POS Opening Entry",
			depends_on_name=missing_opening,
			required_stage="STAGE2",
			applies_to_stage="STAGE2",
		)
		release_stage2_worker_lease(wid, batch.claim_token)

		self.assertEqual(res.outcome, "DEFERRED_UNMET")
		self.assertEqual(res.unmet_stage2_deps, 1)
		self.assertEqual(res.new_inbox_status, "RECEIVED")
		self.assertEqual(res.blocked_anchors, ())
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "RECEIVED")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "unmet_stage2_deps"), 1)
		# Missing anchor was NOT fabricated as satisfied
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
				(make_anchor_doc_key("POS Opening Entry", missing_opening),),
			)[0][0],
			0,
		)

	# ------------------------------------------------------------------
	# Test 6: Permanent DLQ propagates downstream & leaves unrelated untouched
	# ------------------------------------------------------------------
	def test_06_permanent_dlq_propagates_downstream_and_leaves_unrelated_untouched(self) -> None:
		br = self._register_branch("T06")
		open_eid, open_name = self._insert_event(
			branch_id=br, branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry", stage2_priority=10
		)
		inv_eid, inv_name = self._insert_event(
			branch_id=br, branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice", unmet_stage2_deps=1
		)
		ret_eid, ret_name = self._insert_event(
			branch_id=br, branch_seq_id=3, event_type="POS Invoice", source_doctype="POS Invoice", unmet_stage2_deps=1
		)
		close_eid, _ = self._insert_event(
			branch_id=br, branch_seq_id=4, event_type="POS Closing", source_doctype="POS Closing Entry", stage2_priority=40, unmet_stage2_deps=1
		)
		unrelated_eid, _ = self._insert_event(
			branch_id=br, branch_seq_id=5, event_type="POS Invoice", source_doctype="POS Invoice", unmet_stage2_deps=0
		)

		self._add_dep(event_id=inv_eid, branch_id=br, depends_on_doctype="POS Opening Entry", depends_on_name=open_name)
		self._add_dep(event_id=ret_eid, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=inv_name)
		self._add_dep(event_id=close_eid, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=ret_name, required_stage="PROCESSED")
		frappe.db.commit()

		wid = self._new_worker_id("T06")
		b = claim_next_stage2_batch(worker_id=wid, batch_size=1, branch_ids=[br])
		self.assertEqual([e.event_id for e in b.events], [open_eid])

		# Permanently dead-letter opening entry -> enqueues L10 BLOCK task
		_, enq = mark_claimed_event_dead_letter_and_enqueue_propagation(
			open_eid,
			worker_id=wid,
			claim_token=b.claim_token,
			expected_fence_version=b.events[0].fence_version,
			error_message="Invalid POS Profile on Opening Entry",
		)
		release_stage2_worker_lease(wid, b.claim_token)
		self.assertTrue(enq)

		# Drain multi-hop propagation (Opening -> Inv -> Ret -> Closing)
		hops = 0
		while hops < 10:
			res = process_dlq_propagation_batch(worker_id=self._new_worker_id(f"PROP{hops}"), batch_limit=50)
			if res.task_id is None:
				break
			hops += 1

		self.assertEqual(hops, 4)  # Opening, Inv, Ret, Closing
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", open_eid, "status"), "DEAD_LETTER")
		for dep_eid in (inv_eid, ret_eid, close_eid):
			row = frappe.db.get_value(
				"Branch Sync Inbox",
				dep_eid,
				["status", "resume_status", "blocked_reason_summary"],
				as_dict=True,
			)
			self.assertEqual(row["status"], "BLOCKED_BY_DEPENDENCY")
			self.assertEqual(row["resume_status"], "RECEIVED")
			self.assertIn("Blocked by dead-letter upstream", row["blocked_reason_summary"] or "")

		# Unrelated event MUST remain completely untouched!
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", unrelated_eid, "status"), "RECEIVED")
		self.assertIsNone(frappe.db.get_value("Branch Sync Inbox", unrelated_eid, "blocked_reason_summary"))

		# Reopen DLQ root & propagate UNBLOCK -> restores all 3 downstream events cleanly!
		self.assertTrue(reopen_dead_letter_event_and_enqueue_unblock(open_eid))
		for i in range(10):
			ures = process_dlq_propagation_batch(worker_id=self._new_worker_id(f"UNB{i}"), batch_limit=50)
			if ures.task_id is None:
				break
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", open_eid, "status"), "RECEIVED")
		for dep_eid in (inv_eid, ret_eid, close_eid):
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", dep_eid, "status"), "RECEIVED")
			self.assertIsNone(frappe.db.get_value("Branch Sync Inbox", dep_eid, "resume_status"))
			self.assertIsNone(frappe.db.get_value("Branch Sync Inbox", dep_eid, "blocked_reason_summary"))

	# ------------------------------------------------------------------
	# Test 7: Retryable failure does NOT propagate permanent dead-letter
	# ------------------------------------------------------------------
	def test_07_retryable_failure_does_not_propagate_dead_letter(self) -> None:
		br = self._register_branch("T07")
		up_eid, up_name = self._insert_event(branch_id=br, branch_seq_id=1, stage2_priority=10)
		down_eid, _ = self._insert_event(branch_id=br, branch_seq_id=2, unmet_stage2_deps=1)
		self._add_dep(event_id=down_eid, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=up_name)
		frappe.db.commit()

		wid = self._new_worker_id("T07")
		b = claim_next_stage2_batch(worker_id=wid, batch_size=5, branch_ids=[br])
		self.assertEqual([e.event_id for e in b.events], [up_eid])

		# Transition upstream to retryable STAGE2_RETRY_WAIT (NOT DEAD_LETTER)
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			fenced_update_claimed_event_in_tx(
				up_eid,
				worker_id=wid,
				claim_token=b.claim_token,
				expected_fence_version=b.events[0].fence_version,
				updates={
					"status": "STAGE2_RETRY_WAIT",
					"retry_count": 1,
					"next_retry_at": frappe.utils.now_datetime() + timedelta(seconds=30),
					"error_log": "Temporary DB lock timeout",
				},
			)
		release_stage2_worker_lease(wid, b.claim_token)

		# Zero L10 tasks, zero blocked anchors, downstream stays cleanly RECEIVED (not BLOCKED_BY_DEPENDENCY!)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` = %s", (up_name,))[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
				(make_anchor_doc_key("POS Invoice", up_name),),
			)[0][0],
			0,
		)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", down_eid, "status"), "RECEIVED")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", down_eid, "unmet_stage2_deps"), 1)

	# ------------------------------------------------------------------
	# Test 8: Duplicate propagation attempts are idempotent & deduplicated
	# ------------------------------------------------------------------
	def test_08_duplicate_propagation_attempts_are_idempotent(self) -> None:
		br = self._register_branch("T08")
		root_eid, root_name = self._insert_event(branch_id=br, branch_seq_id=1, status="DEAD_LETTER")
		dep_eid, _ = self._insert_event(branch_id=br, branch_seq_id=2, unmet_stage2_deps=1)
		self._add_dep(event_id=dep_eid, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=root_name)
		frappe.db.commit()

		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			enq1 = mark_anchor_dead_letter_in_tx("POS Invoice", root_name, dead_letter_event_id=root_eid)
			enq2 = mark_anchor_dead_letter_in_tx("POS Invoice", root_name, dead_letter_event_id=root_eid)

		self.assertTrue(enq1)
		self.assertFalse(enq2)
		pending_cnt = frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` = %s AND `status` = 'PENDING'",
			(root_name,),
		)[0][0]
		self.assertEqual(pending_cnt, 1)

		res1 = process_dlq_propagation_batch(worker_id=self._new_worker_id("T08_1"))
		self.assertEqual(res1.transitioned_events, (dep_eid,))
		fence_after_first = int(frappe.db.get_value("Branch Sync Inbox", dep_eid, "fence_version"))

		# Drain child task, then deliberately re-enqueue same root BLOCK -> must be zero-mutation no-op!
		process_dlq_propagation_batch(worker_id=self._new_worker_id("T08_2"))
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			mark_anchor_dead_letter_in_tx("POS Invoice", root_name, dead_letter_event_id=root_eid)
		res_dup = process_dlq_propagation_batch(worker_id=self._new_worker_id("T08_3"))
		self.assertEqual(res_dup.transitioned_events, ())
		self.assertEqual(res_dup.enqueued_child_roots, ())
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", dep_eid, "fence_version")), fence_after_first)

	# ------------------------------------------------------------------
	# Test 9: Dependency cycles & diamonds terminate cleanly without loops
	# ------------------------------------------------------------------
	def test_09_dependency_cycles_and_diamonds_terminate_without_loops(self) -> None:
		br = self._register_branch("T09")
		# 3-node cycle: A -> B -> C -> A, plus diamond branch B -> D and C -> D
		e_a, d_a = self._insert_event(branch_id=br, branch_seq_id=1, status="DEAD_LETTER")
		e_b, d_b = self._insert_event(branch_id=br, branch_seq_id=2, unmet_stage2_deps=1)
		e_c, d_c = self._insert_event(branch_id=br, branch_seq_id=3, unmet_stage2_deps=1)
		e_d, d_d = self._insert_event(branch_id=br, branch_seq_id=4, unmet_stage2_deps=2)

		self._add_dep(event_id=e_b, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=d_a)
		self._add_dep(event_id=e_c, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=d_b)
		self._add_dep(event_id=e_a, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=d_c)  # cycle back to A!
		self._add_dep(event_id=e_d, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=d_b)  # diamond left
		self._add_dep(event_id=e_d, branch_id=br, depends_on_doctype="POS Invoice", depends_on_name=d_c)  # diamond right
		frappe.db.commit()

		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			mark_anchor_dead_letter_in_tx("POS Invoice", d_a, dead_letter_event_id=e_a)

		steps = 0
		transition_counts: dict[str, int] = {}
		while steps < 20:
			res = process_dlq_propagation_batch(worker_id=self._new_worker_id(f"CYC{steps}"), batch_limit=10)
			if res.task_id is None:
				break
			steps += 1
			for eid in res.transitioned_events:
				transition_counts[eid] = transition_counts.get(eid, 0) + 1

		# Must terminate in finite bounded steps (<= 4 tasks: A, B, C, D) with NO infinite loop!
		self.assertLessEqual(steps, 4)
		# Each dependent B, C, D transitioned AT MOST ONCE; root A stayed DEAD_LETTER (0 transitions)
		self.assertEqual(transition_counts, {e_b: 1, e_c: 1, e_d: 1})
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", e_a, "status"), "DEAD_LETTER")
		for eid in (e_b, e_c, e_d):
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "BLOCKED_BY_DEPENDENCY")

		pending_after = frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `status` = 'PENDING' AND `root_docname` LIKE %s",
			(f"%{self._run_tag}%",),
		)[0][0]
		self.assertEqual(pending_after, 0)

	# ------------------------------------------------------------------
	# Test 10: Bounded recomputation & bounded DLQ propagation resume cleanly
	# ------------------------------------------------------------------
	def test_10_bounded_recompute_and_bounded_dlq_propagation_resume_cleanly(self) -> None:
		br = self._register_branch("T10")
		up_name = f"{br}-ROOT-OPEN"
		self._anchor_keys.append(make_anchor_doc_key("POS Opening Entry", up_name))
		self._dlq_roots.append(("POS Opening Entry", up_name))

		# Create 25 downstream events depending on up_name
		eids: list[str] = []
		for i in range(1, 26):
			eid, _ = self._insert_event(
				branch_id=br,
				branch_seq_id=i,
				event_id=f"P22S3-{self._run_tag}-R{i:03d}",
				unmet_stage2_deps=1,
			)
			self._add_dep(event_id=eid, branch_id=br, depends_on_doctype="POS Opening Entry", depends_on_name=up_name)
			eids.append(eid)
		frappe.db.commit()

		# Satisfy anchor -> enqueues all 25 events in L9
		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			sat = satisfy_anchor_in_tx("POS Opening Entry", up_name, branch_id=br, stage="STAGE2")
		self.assertEqual(len(sat.enqueued_recompute_events), 25)

		# Drain in strictly bounded batches of limit=10 -> 10, 10, 5, 0 in deterministic ASC order!
		d1 = drain_dependency_recompute_batch(limit=10, event_ids_filter=eids)
		self.assertEqual(len(d1.processed_events), 10)
		self.assertEqual(d1.processed_events, tuple(eids[:10]))
		self.assertEqual(d1.remaining_in_queue, 15)

		d2 = drain_dependency_recompute_batch(limit=10, event_ids_filter=eids)
		self.assertEqual(len(d2.processed_events), 10)
		self.assertEqual(d2.processed_events, tuple(eids[10:20]))
		self.assertEqual(d2.remaining_in_queue, 5)

		d3 = drain_dependency_recompute_batch(limit=10, event_ids_filter=eids)
		self.assertEqual(len(d3.processed_events), 5)
		self.assertEqual(d3.processed_events, tuple(eids[20:]))
		self.assertEqual(d3.remaining_in_queue, 0)

		d4 = drain_dependency_recompute_batch(limit=10, event_ids_filter=eids)
		self.assertEqual(d4.processed_events, ())

		# Also verify bounded L10 DLQ propagation (batch_limit=3 across 8 direct dependents -> 3, 3, 2)
		br_dlq = self._register_branch("T10_DLQ")
		root_eid, root_name = self._insert_event(branch_id=br_dlq, branch_seq_id=1, status="DEAD_LETTER")
		dep_list: list[str] = []
		for i in range(1, 9):
			deid, _ = self._insert_event(
				branch_id=br_dlq,
				branch_seq_id=i + 1,
				event_id=f"P22S3-{self._run_tag}-D{i:03d}",
				unmet_stage2_deps=1,
			)
			self._add_dep(event_id=deid, branch_id=br_dlq, depends_on_doctype="POS Invoice", depends_on_name=root_name)
			dep_list.append(deid)
		frappe.db.commit()

		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
			mark_anchor_dead_letter_in_tx("POS Invoice", root_name, dead_letter_event_id=root_eid)

		p1 = process_dlq_propagation_batch(worker_id=self._new_worker_id("P1"), batch_limit=3)
		self.assertEqual(p1.transitioned_events, tuple(dep_list[:3]))
		self.assertFalse(p1.task_completed)

		p2 = process_dlq_propagation_batch(worker_id=self._new_worker_id("P2"), batch_limit=3)
		self.assertEqual(p2.transitioned_events, tuple(dep_list[3:6]))
		self.assertFalse(p2.task_completed)

		p3 = process_dlq_propagation_batch(worker_id=self._new_worker_id("P3"), batch_limit=3)
		self.assertEqual(p3.transitioned_events, tuple(dep_list[6:]))
		self.assertTrue(p3.task_completed)

	# ------------------------------------------------------------------
	# Test 11: Concurrent anchor satisfaction & recomputation (real multi-conn)
	# ------------------------------------------------------------------
	def test_11_concurrent_anchor_satisfaction_and_recomputation_real_multiconnection(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)

		br = self._register_branch("T11")
		# Downstream event D depends on 6 distinct upstream invoices U1..U6
		down_eid, _ = self._insert_event(
			branch_id=br, branch_seq_id=100, event_type="POS Closing", source_doctype="POS Closing Entry", unmet_stage2_deps=6
		)
		up_names: list[str] = []
		for i in range(1, 7):
			uname = f"{br}-UP-{i}"
			up_names.append(uname)
			self._add_dep(
				event_id=down_eid,
				branch_id=br,
				depends_on_doctype="POS Invoice",
				depends_on_name=uname,
				required_stage="STAGE2",
				applies_to_stage="STAGE2",
			)
		frappe.db.commit()

		# 6 threads satisfy U1..U6 concurrently while 2 threads simultaneously drain L9 recompute!
		barrier = threading.Barrier(8)
		errors: list[BaseException] = []

		def _satisfy_worker(docname: str) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS):
					satisfy_anchor_in_tx("POS Invoice", docname, branch_id=br, stage="STAGE2")
			except BaseException as exc:
				errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _recompute_worker() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				for _ in range(6):
					drain_dependency_recompute_batch(limit=10, event_ids_filter=[down_eid])
			except BaseException as exc:
				errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		threads = [threading.Thread(target=_satisfy_worker, args=(u,)) for u in up_names]
		threads.extend(threading.Thread(target=_recompute_worker) for _ in range(2))
		for t in threads:
			t.start()
		for t in threads:
			t.join(timeout=30)

		self.assertEqual(errors, [], f"Concurrent anchor/recompute errors: {errors}")

		# Final drain pass guarantees zero lost wakeups and exact unmet_stage2_deps == 0!
		drain_dependency_recompute_batch(limit=10, event_ids_filter=[down_eid])
		frappe.db.rollback()

		unsat_l8 = frappe.db.sql(
			"SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s AND `is_satisfied` = 0",
			(down_eid,),
		)[0][0]
		self.assertEqual(unsat_l8, 0)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", down_eid, "unmet_stage2_deps"), 0)

		# Downstream event is now cleanly claimable!
		wid = self._new_worker_id("T11_CLAIM")
		batch = claim_next_stage2_batch(worker_id=wid, batch_size=5, branch_ids=[br])
		self.assertIsNotNone(batch)
		self.assertEqual([e.event_id for e in batch.events], [down_eid])
		release_stage2_worker_lease(wid, batch.claim_token)

	# ------------------------------------------------------------------
	# Test 12: Stale worker cannot satisfy anchor or release dependents
	# ------------------------------------------------------------------
	def test_12_stale_worker_cannot_satisfy_anchor_or_release_dependents(self) -> None:
		br = self._register_branch("T12")
		open_eid, open_name = self._insert_event(
			branch_id=br, branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry", stage2_priority=10
		)
		inv_eid, _ = self._insert_event(
			branch_id=br, branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice", unmet_stage2_deps=1
		)
		self._add_dep(event_id=inv_eid, branch_id=br, depends_on_doctype="POS Opening Entry", depends_on_name=open_name)
		frappe.db.commit()

		t0 = datetime(2026, 12, 2, 10, 0, 0)
		w1 = self._new_worker_id("STALE_W1")
		b1 = claim_next_stage2_batch(worker_id=w1, batch_size=5, lease_ttl_seconds=10, now=t0, branch_ids=[br])
		self.assertEqual([e.event_id for e in b1.events], [open_eid])

		# Lease expires -> recovered & reclaimed by Worker 2
		t_exp = t0 + timedelta(seconds=20)
		recover_expired_stage2_inbox_leases(now=t_exp, branch_ids=[br])
		w2 = self._new_worker_id("NEW_W2")
		b2 = claim_next_stage2_batch(worker_id=w2, batch_size=5, lease_ttl_seconds=300, now=t_exp + timedelta(seconds=1), branch_ids=[br])
		self.assertEqual([e.event_id for e in b2.events], [open_eid])

		# Stale Worker 1 tries to complete & satisfy anchor -> MUST raise FencingLostError!
		with self.assertRaises(FencingLostError):
			complete_claimed_event_and_satisfy_anchor(
				open_eid,
				worker_id=w1,
				claim_token=b1.claim_token,
				expected_fence_version=b1.events[0].fence_version,
				target_status="PROCESSED",
				now=t_exp + timedelta(seconds=2),
			)

		# Stale Worker 1 also CANNOT dead-letter & enqueue propagation!
		with self.assertRaises(FencingLostError):
			mark_claimed_event_dead_letter_and_enqueue_propagation(
				open_eid,
				worker_id=w1,
				claim_token=b1.claim_token,
				expected_fence_version=b1.events[0].fence_version,
				error_message="Stale worker error",
				now=t_exp + timedelta(seconds=2),
			)

		# Verify L7 anchor untouched, L8 still unsatisfied, L9 empty, L10 empty, inv_eid still blocked!
		frappe.db.rollback()
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Opening Entry", open_name),))[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql("SELECT `is_satisfied` FROM `jk_sync_dependency` WHERE `event_id` = %s", (inv_eid,))[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_recompute` WHERE `event_id` = %s", (inv_eid,))[0][0],
			0,
		)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", inv_eid, "unmet_stage2_deps"), 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", open_eid, "locked_by"), w2)
		release_stage2_worker_lease(w2, b2.claim_token)

	# ------------------------------------------------------------------
	# Test 13: Transaction failure rolls back all anchor, dep & DLQ changes
	# ------------------------------------------------------------------
	def test_13_transaction_failure_rolls_back_anchor_dependency_and_dlq_changes(self) -> None:
		br = self._register_branch("T13")
		open_eid, open_name = self._insert_event(
			branch_id=br, branch_seq_id=1, event_type="POS Opening", source_doctype="POS Opening Entry", stage2_priority=10
		)
		inv_eid, _ = self._insert_event(
			branch_id=br, branch_seq_id=2, event_type="POS Invoice", source_doctype="POS Invoice", unmet_stage2_deps=1
		)
		self._add_dep(event_id=inv_eid, branch_id=br, depends_on_doctype="POS Opening Entry", depends_on_name=open_name)
		frappe.db.commit()

		wid = self._new_worker_id("T13")
		b = claim_next_stage2_batch(worker_id=wid, batch_size=5, branch_ids=[br])
		self.assertEqual([e.event_id for e in b.events], [open_eid])

		# Case A: Inject failure at L9 INSERT during complete_claimed_event_and_satisfy_anchor
		real_sql = frappe.db.sql

		def _fail_at_l9(*args, **kwargs):
			query = args[0] if args else kwargs.get("query")
			if isinstance(query, str) and "INSERT IGNORE INTO `jk_sync_dep_recompute`" in query:
				raise RuntimeError("Injected L9 failure")
			return real_sql(*args, **kwargs)

		with patch.object(frappe.db, "sql", side_effect=_fail_at_l9):
			with self.assertRaises(RuntimeError):
				complete_claimed_event_and_satisfy_anchor(
					open_eid,
					worker_id=wid,
					claim_token=b.claim_token,
					expected_fence_version=b.events[0].fence_version,
					target_status="PROCESSED",
				)

		# L3, L7, L8, L9 MUST ALL roll back atomically!
		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", open_eid, "status"), "STAGE2_PROCESSING")
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Opening Entry", open_name),))[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql("SELECT `is_satisfied` FROM `jk_sync_dependency` WHERE `event_id` = %s", (inv_eid,))[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_recompute` WHERE `event_id` = %s", (inv_eid,))[0][0],
			0,
		)

		# Case B: Inject failure at L10 INSERT during mark_claimed_event_dead_letter_and_enqueue_propagation
		def _fail_at_l10(*args, **kwargs):
			query = args[0] if args else kwargs.get("query")
			if isinstance(query, str) and "INSERT INTO `jk_sync_dlq_propagation`" in query:
				raise RuntimeError("Injected L10 failure")
			return real_sql(*args, **kwargs)

		with patch.object(frappe.db, "sql", side_effect=_fail_at_l10):
			with self.assertRaises(RuntimeError):
				mark_claimed_event_dead_letter_and_enqueue_propagation(
					open_eid,
					worker_id=wid,
					claim_token=b.claim_token,
					expected_fence_version=b.events[0].fence_version,
					error_message="Should roll back",
				)

		# L3, L7, L10 MUST ALL roll back atomically!
		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", open_eid, "status"), "STAGE2_PROCESSING")
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s", (make_anchor_doc_key("POS Opening Entry", open_name),))[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` = %s", (open_name,))[0][0],
			0,
		)
		release_stage2_worker_lease(wid, b.claim_token)

	# ------------------------------------------------------------------
	# Test 14 (A1 Case 1): Concurrent dependency registration with overlapping upstream L7 anchors
	# ------------------------------------------------------------------
	def test_14_a1_concurrent_registration_overlapping_upstream_l7_anchors(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 10, 0, 0)

		# Subcase A: Two concurrent workers register the SAME missing upstream anchor (upstream < own1 < own2)
		br1 = self._register_branch("T14_A1")
		br2 = self._register_branch("T14_A2")
		shared_missing_up = f"P22A1-{self._run_tag}-INV-000"
		self._anchor_keys.append(make_anchor_doc_key("POS Invoice", shared_missing_up))

		ev1, inv1 = self._insert_event(
			branch_id=br1,
			branch_seq_id=1,
			source_doctype="POS Invoice",
			source_docname=f"P22A1-{self._run_tag}-INV-001",
		)
		ev2, inv2 = self._insert_event(
			branch_id=br2,
			branch_seq_id=1,
			source_doctype="POS Invoice",
			source_docname=f"P22A1-{self._run_tag}-INV-002",
		)
		frappe.db.commit()

		w1 = self._new_worker_id("T14_W1")
		w2 = self._new_worker_id("T14_W2")
		b1 = claim_next_stage2_batch(worker_id=w1, batch_size=5, now=t0, branch_ids=[br1])
		b2 = claim_next_stage2_batch(worker_id=w2, batch_size=5, now=t0, branch_ids=[br2])
		self.assertIsNotNone(b1)
		self.assertIsNotNone(b2)
		self.assertEqual([e.event_id for e in b1.events], [ev1])
		self.assertEqual([e.event_id for e in b2.events], [ev2])

		barrier = threading.Barrier(2)
		results: dict[str, object] = {}
		errors: list[tuple[str, BaseException]] = []

		def _reg_worker(
			label: str,
			eid: str,
			wid: str,
			token: str,
			fence: int,
			dep_dt: str,
			dep_dn: str,
		) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				results[label] = register_missing_dependency_and_defer(
					eid,
					worker_id=wid,
					claim_token=token,
					expected_fence_version=fence,
					depends_on_doctype=dep_dt,
					depends_on_name=dep_dn,
					required_stage="STAGE2",
					applies_to_stage="STAGE2",
					now=t0 + timedelta(seconds=1),
				)
			except BaseException as exc:
				errors.append((label, exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t1 = threading.Thread(
			target=_reg_worker,
			args=("w1", ev1, w1, b1.claim_token, b1.events[0].fence_version, "POS Invoice", shared_missing_up),
		)
		t2 = threading.Thread(
			target=_reg_worker,
			args=("w2", ev2, w2, b2.claim_token, b2.events[0].fence_version, "POS Invoice", shared_missing_up),
		)
		t1.start()
		t2.start()
		t1.join(timeout=30)
		t2.join(timeout=30)

		release_stage2_worker_lease(w1, b1.claim_token)
		release_stage2_worker_lease(w2, b2.claim_token)

		self.assertEqual(errors, [], f"Subcase A unexpected concurrent errors: {errors}")
		self.assertEqual(results["w1"].outcome, "DEFERRED_UNMET")
		self.assertEqual(results["w2"].outcome, "DEFERRED_UNMET")

		frappe.db.rollback()
		for eid, inv_dn in ((ev1, inv1), (ev2, inv2)):
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "RECEIVED")
			self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid, "unmet_stage2_deps")), 1)
			self.assertIsNone(frappe.db.get_value("Branch Sync Inbox", eid, "locked_by"))
			self.assertEqual(
				frappe.db.sql(
					"SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s AND `depends_on_name` = %s AND `is_satisfied` = 0",
					(eid, shared_missing_up),
				)[0][0],
				1,
			)
			# No spurious placeholder own-anchor row created for normal deferral
			self.assertEqual(
				frappe.db.sql(
					"SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
					(make_anchor_doc_key("POS Invoice", inv_dn),),
				)[0][0],
				0,
			)

		# Subcase B: Overlapping EXISTING (unsatisfied) upstream anchor with own1 < own2 < upstream
		br3 = self._register_branch("T14_B1")
		br4 = self._register_branch("T14_B2")
		shared_existing_open = f"P22A1-{self._run_tag}-OPEN-EXIST"
		shared_existing_key = make_anchor_doc_key("POS Opening Entry", shared_existing_open)
		self._anchor_keys.append(shared_existing_key)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dep_anchor` (
				`doc_key`, `stage2_done`, `processed`,
				`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
			)
			VALUES (%s, 0, 0, NULL, 0, %s)
			""",
			(shared_existing_key, t0),
		)
		ev3, _ = self._insert_event(
			branch_id=br3, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-INV-B1"
		)
		ev4, _ = self._insert_event(
			branch_id=br4, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-INV-B2"
		)
		frappe.db.commit()

		w3 = self._new_worker_id("T14_W3")
		w4 = self._new_worker_id("T14_W4")
		b3 = claim_next_stage2_batch(worker_id=w3, batch_size=5, now=t0, branch_ids=[br3])
		b4 = claim_next_stage2_batch(worker_id=w4, batch_size=5, now=t0, branch_ids=[br4])

		barrier_b = threading.Barrier(2)
		results_b: dict[str, object] = {}
		errors_b: list[tuple[str, BaseException]] = []

		def _reg_worker_b(label: str, eid: str, wid: str, token: str, fence: int) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier_b.wait(timeout=15)
				results_b[label] = register_missing_dependency_and_defer(
					eid,
					worker_id=wid,
					claim_token=token,
					expected_fence_version=fence,
					depends_on_doctype="POS Opening Entry",
					depends_on_name=shared_existing_open,
					required_stage="STAGE2",
					applies_to_stage="STAGE2",
					now=t0 + timedelta(seconds=1),
				)
			except BaseException as exc:
				errors_b.append((label, exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t3 = threading.Thread(target=_reg_worker_b, args=("w3", ev3, w3, b3.claim_token, b3.events[0].fence_version))
		t4 = threading.Thread(target=_reg_worker_b, args=("w4", ev4, w4, b4.claim_token, b4.events[0].fence_version))
		t3.start()
		t4.start()
		t3.join(timeout=30)
		t4.join(timeout=30)

		release_stage2_worker_lease(w3, b3.claim_token)
		release_stage2_worker_lease(w4, b4.claim_token)

		self.assertEqual(errors_b, [], f"Subcase B unexpected concurrent errors: {errors_b}")
		self.assertEqual(results_b["w3"].outcome, "DEFERRED_UNMET")
		self.assertEqual(results_b["w4"].outcome, "DEFERRED_UNMET")
		frappe.db.rollback()
		for eid in (ev3, ev4):
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "RECEIVED")
			self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", eid, "unmet_stage2_deps")), 1)

	# ------------------------------------------------------------------
	# Test 15 (A1 Case 2): Concurrent registration where Event A's own L7 key is Event B's upstream anchor
	#                      + SQL lock-order verification (zero post-L8 L7 locks) + prelocked guard
	# ------------------------------------------------------------------
	def test_15_a1_concurrent_registration_own_key_is_other_upstream_anchor(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 10, 10, 0)

		# Subcase A: Seed BOTH anchor rows (K_LOW < K_HIGH) so MariaDB takes real contending record locks.
		# Event A (own_key=K_LOW) registers dep on K_HIGH; Event B (own_key=K_HIGH) registers dep on K_LOW.
		# Both MUST acquire L7 locks in identical ascending order (K_LOW then K_HIGH) -> zero deadlocks.
		br_a = self._register_branch("T15_A")
		br_b = self._register_branch("T15_B")
		doc_low = f"P22A1-{self._run_tag}-REC-A"
		doc_high = f"P22A1-{self._run_tag}-REC-B"
		key_low = make_anchor_doc_key("POS Invoice", doc_low)
		key_high = make_anchor_doc_key("POS Invoice", doc_high)
		self.assertLess(key_low, key_high)
		self._anchor_keys.extend([key_low, key_high])

		for dk in (key_low, key_high):
			frappe.db.sql(
				"""
				INSERT INTO `jk_sync_dep_anchor` (
					`doc_key`, `stage2_done`, `processed`,
					`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
				)
				VALUES (%s, 0, 0, NULL, 0, %s)
				""",
				(dk, t0),
			)

		ev_a, _ = self._insert_event(
			branch_id=br_a, branch_seq_id=1, source_doctype="POS Invoice", source_docname=doc_low
		)
		ev_b, _ = self._insert_event(
			branch_id=br_b, branch_seq_id=1, source_doctype="POS Invoice", source_docname=doc_high
		)
		frappe.db.commit()

		w_a = self._new_worker_id("T15_WA")
		w_b = self._new_worker_id("T15_WB")
		ba = claim_next_stage2_batch(worker_id=w_a, batch_size=5, now=t0, branch_ids=[br_a])
		bb = claim_next_stage2_batch(worker_id=w_b, batch_size=5, now=t0, branch_ids=[br_b])
		self.assertEqual([e.event_id for e in ba.events], [ev_a])
		self.assertEqual([e.event_id for e in bb.events], [ev_b])

		barrier = threading.Barrier(2)
		res_map: dict[str, object] = {}
		errors: list[tuple[str, BaseException]] = []

		def _mutual_worker(label: str, eid: str, wid: str, token: str, fence: int, dep_dn: str) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				res_map[label] = register_missing_dependency_and_defer(
					eid,
					worker_id=wid,
					claim_token=token,
					expected_fence_version=fence,
					depends_on_doctype="POS Invoice",
					depends_on_name=dep_dn,
					required_stage="STAGE2",
					applies_to_stage="STAGE2",
					now=t0 + timedelta(seconds=1),
				)
			except BaseException as exc:
				errors.append((label, exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		ta = threading.Thread(
			target=_mutual_worker, args=("A", ev_a, w_a, ba.claim_token, ba.events[0].fence_version, doc_high)
		)
		tb = threading.Thread(
			target=_mutual_worker, args=("B", ev_b, w_b, bb.claim_token, bb.events[0].fence_version, doc_low)
		)
		ta.start()
		tb.start()
		ta.join(timeout=30)
		tb.join(timeout=30)

		release_stage2_worker_lease(w_a, ba.claim_token)
		release_stage2_worker_lease(w_b, bb.claim_token)

		self.assertEqual(errors, [], f"Mutual own_key/upstream contention raised error: {errors}")
		self.assertEqual(res_map["A"].outcome, "DEFERRED_UNMET")
		self.assertEqual(res_map["B"].outcome, "DEFERRED_UNMET")

		frappe.db.rollback()
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s AND `depends_on_name` = %s",
				(ev_a, doc_high),
			)[0][0],
			1,
		)
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s AND `depends_on_name` = %s",
				(ev_b, doc_low),
			)[0][0],
			1,
		)

		# Subcase B: SQL trace proves ZERO L7 locking queries or L7 INSERT IGNORE occur AFTER L8 INSERT IGNORE
		# even when registering a dependency on an ALREADY DEAD-LETTERED upstream anchor (BLOCKED_PERMANENT path)!
		br_s = self._register_branch("T15_SPY")
		dead_up_name = f"P22A1-{self._run_tag}-DEAD-UP"
		dead_up_key = make_anchor_doc_key("POS Opening Entry", dead_up_name)
		self._anchor_keys.append(dead_up_key)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dep_anchor` (
				`doc_key`, `stage2_done`, `processed`,
				`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
			)
			VALUES (%s, 0, 0, %s, 0, %s)
			""",
			(dead_up_key, f"DEAD-EID-{self._run_tag}", t0),
		)
		ev_s, inv_s = self._insert_event(
			branch_id=br_s, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-SPY-INV"
		)
		own_s_key = make_anchor_doc_key("POS Invoice", inv_s)
		frappe.db.commit()

		ws = self._new_worker_id("T15_WS")
		bs = claim_next_stage2_batch(worker_id=ws, batch_size=5, now=t0, branch_ids=[br_s])
		self.assertEqual([e.event_id for e in bs.events], [ev_s])

		trace: list[tuple[str, object]] = []
		real_sql = frappe.db.sql

		def _spy_sql(*args, **kwargs):
			query = args[0] if args else kwargs.get("query", "")
			values = args[1] if len(args) > 1 else kwargs.get("values")
			if isinstance(query, str):
				q_norm = " ".join(query.split())
				if "jk_sync_dep_anchor" in q_norm or "INSERT IGNORE INTO `jk_sync_dependency`" in q_norm:
					trace.append((q_norm, values))
			return real_sql(*args, **kwargs)

		with patch.object(frappe.db, "sql", side_effect=_spy_sql):
			res_s = register_missing_dependency_and_defer(
				ev_s,
				worker_id=ws,
				claim_token=bs.claim_token,
				expected_fence_version=bs.events[0].fence_version,
				depends_on_doctype="POS Opening Entry",
				depends_on_name=dead_up_name,
				required_stage="STAGE2",
				applies_to_stage="STAGE2",
				now=t0 + timedelta(seconds=2),
			)
		release_stage2_worker_lease(ws, bs.claim_token)

		self.assertEqual(res_s.outcome, "BLOCKED_PERMANENT")
		self.assertEqual(res_s.new_inbox_status, "BLOCKED_BY_DEPENDENCY")

		l8_indices = [i for i, (q, _) in enumerate(trace) if "INSERT IGNORE INTO `jk_sync_dependency`" in q]
		self.assertEqual(len(l8_indices), 1)
		l8_idx = l8_indices[0]

		# Every L7 lock query (FOR UPDATE / LOCK IN SHARE MODE) and L7 INSERT IGNORE MUST precede L8 INSERT IGNORE
		post_l8_l7_locks = [
			(q, v)
			for q, v in trace[l8_idx + 1 :]
			if "jk_sync_dep_anchor" in q
			and ("FOR UPDATE" in q or "LOCK IN SHARE MODE" in q or "INSERT IGNORE" in q)
		]
		self.assertEqual(
			post_l8_l7_locks,
			[],
			f"Detected forbidden post-L8 L7 lock/insert queries: {post_l8_l7_locks}",
		)
		# Verify own_key was materialized BEFORE L8 and updated to blocked_by_upstream=1
		self.assertEqual(
			int(
				frappe.db.sql(
					"SELECT `blocked_by_upstream` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
					(own_s_key,),
				)[0][0]
			),
			1,
		)

		# Subcase C: Explicit SyncTransactionBrokenError guard when _prelocked_l7_keys is missing a required key
		br_g = self._register_branch("T15_GUARD")
		ev_g, _ = self._insert_event(
			branch_id=br_g, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-GRD"
		)
		self._add_dep(event_id=ev_g, branch_id=br_g, depends_on_doctype="POS Opening Entry", depends_on_name=dead_up_name)
		frappe.db.commit()

		wg = self._new_worker_id("T15_WG")
		bg = claim_next_stage2_batch(worker_id=wg, batch_size=5, now=t0, branch_ids=[br_g])
		self.assertEqual([e.event_id for e in bg.events], [ev_g])

		with self.assertRaises(SyncTransactionBrokenError):
			with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
				evaluate_claimed_event_dependencies_in_tx(
					ev_g,
					worker_id=wg,
					claim_token=bg.claim_token,
					expected_fence_version=bg.events[0].fence_version,
					now=t0 + timedelta(seconds=3),
					_prelocked_anchors={},
					_prelocked_l7_keys={dead_up_key},  # intentionally missing own_key!
				)
		with self.assertRaises(SyncTransactionBrokenError):
			with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
				evaluate_claimed_event_dependencies_in_tx(
					ev_g,
					worker_id=wg,
					claim_token=bg.claim_token,
					expected_fence_version=bg.events[0].fence_version,
					now=t0 + timedelta(seconds=3),
					_prelocked_anchors={},
					_prelocked_l7_keys=None,  # intentionally omitted!
				)
		release_stage2_worker_lease(wg, bg.claim_token)

	# ------------------------------------------------------------------
	# Test 16 (A1 Case 3): Multiple upstream dependencies in different input orders -> deterministic L7 order
	# ------------------------------------------------------------------
	def test_16_a1_multiple_upstream_deps_different_input_orders_deterministic_l7_order(self) -> None:
		t0 = datetime(2026, 12, 4, 10, 20, 0)
		br1 = self._register_branch("T16_1")
		br2 = self._register_branch("T16_2")

		# Construct 4 upstream keys spanning alphabetically around own_key ("POS Invoice::...-K")
		up_a = ("Customer", f"P22A1-{self._run_tag}-A")
		up_b = ("Item", f"P22A1-{self._run_tag}-B")
		up_m = ("POS Opening Entry", f"P22A1-{self._run_tag}-M")
		up_z = ("Warehouse", f"P22A1-{self._run_tag}-Z")

		ev1, dn1 = self._insert_event(
			branch_id=br1, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-K1"
		)
		ev2, dn2 = self._insert_event(
			branch_id=br2, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-K2"
		)
		# Insert existing L8 deps in scrambled/reverse order for ev1 vs forward order for ev2
		for dt, dn in (up_z, up_m, up_b):
			self._add_dep(event_id=ev1, branch_id=br1, depends_on_doctype=dt, depends_on_name=dn)
		for dt, dn in (up_a, up_b, up_m):
			self._add_dep(event_id=ev2, branch_id=br2, depends_on_doctype=dt, depends_on_name=dn)
		frappe.db.commit()

		w1 = self._new_worker_id("T16_W1")
		w2 = self._new_worker_id("T16_W2")
		b1 = claim_next_stage2_batch(worker_id=w1, batch_size=5, now=t0, branch_ids=[br1])
		b2 = claim_next_stage2_batch(worker_id=w2, batch_size=5, now=t0, branch_ids=[br2])

		def _capture_registration_locks(eid: str, wid: str, token: str, fence: int, new_dt: str, new_dn: str):
			l7_locks: list[tuple[str, str]] = []
			post_l8_l7_locks: list[tuple[str, str]] = []
			seen_l8_insert = False
			real_sql = frappe.db.sql

			def _spy(*args, **kwargs):
				nonlocal seen_l8_insert
				q = args[0] if args else kwargs.get("query", "")
				vals = args[1] if len(args) > 1 else kwargs.get("values")
				if isinstance(q, str):
					q_norm = " ".join(q.split())
					if "INSERT IGNORE INTO `jk_sync_dependency`" in q_norm:
						seen_l8_insert = True
					elif "FROM `jk_sync_dep_anchor`" in q_norm and vals:
						mode = "FOR UPDATE" if "FOR UPDATE" in q_norm else ("SHARE" if "LOCK IN SHARE MODE" in q_norm else "OTHER")
						entry = (str(vals[0]), mode)
						if seen_l8_insert:
							post_l8_l7_locks.append(entry)
						else:
							l7_locks.append(entry)
				return real_sql(*args, **kwargs)

			with patch.object(frappe.db, "sql", side_effect=_spy):
				res = register_missing_dependency_and_defer(
					eid,
					worker_id=wid,
					claim_token=token,
					expected_fence_version=fence,
					depends_on_doctype=new_dt,
					depends_on_name=new_dn,
					now=t0 + timedelta(seconds=1),
				)
			return res, l7_locks, post_l8_l7_locks

		res1, locks1, post1 = _capture_registration_locks(ev1, w1, b1.claim_token, b1.events[0].fence_version, up_a[0], up_a[1])
		res2, locks2, post2 = _capture_registration_locks(ev2, w2, b2.claim_token, b2.events[0].fence_version, up_z[0], up_z[1])
		release_stage2_worker_lease(w1, b1.claim_token)
		release_stage2_worker_lease(w2, b2.claim_token)

		self.assertEqual(res1.outcome, "DEFERRED_UNMET")
		self.assertEqual(res2.outcome, "DEFERRED_UNMET")
		self.assertEqual(post1, [], f"ev1 issued L7 locks after L8: {post1}")
		self.assertEqual(post2, [], f"ev2 issued L7 locks after L8: {post2}")

		own1 = make_anchor_doc_key("POS Invoice", dn1)
		own2 = make_anchor_doc_key("POS Invoice", dn2)
		expected_up = [make_anchor_doc_key(dt, dn) for dt, dn in (up_a, up_b, up_m, up_z)]

		expected_seq_1 = [
			(dk, "FOR UPDATE" if dk == own1 else "SHARE")
			for dk in sorted(set(expected_up) | {own1})
		]
		expected_seq_2 = [
			(dk, "FOR UPDATE" if dk == own2 else "SHARE")
			for dk in sorted(set(expected_up) | {own2})
		]
		self.assertEqual(locks1, expected_seq_1)
		self.assertEqual(locks2, expected_seq_2)
		# Verify own_key sits strictly in the middle of the sorted sequence (neither first nor last)
		self.assertEqual([dk for dk, _ in locks1].index(own1), 2)
		self.assertEqual([dk for dk, _ in locks2].index(own2), 2)

		# Also verify direct _lock_stage2_l7_anchors_in_tx deduplication & ascending order on scrambled duplicates
		scrambled = [expected_up[3], expected_up[0], expected_up[2], expected_up[0], expected_up[1], own1]
		direct_locks: list[tuple[str, str]] = []
		real_sql = frappe.db.sql

		def _direct_spy(*args, **kwargs):
			q = args[0] if args else kwargs.get("query", "")
			vals = args[1] if len(args) > 1 else kwargs.get("values")
			if isinstance(q, str) and "FROM `jk_sync_dep_anchor`" in q and vals:
				mode = "FOR UPDATE" if "FOR UPDATE" in q else "SHARE"
				direct_locks.append((str(vals[0]), mode))
			return real_sql(*args, **kwargs)

		with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
			with patch.object(frappe.db, "sql", side_effect=_direct_spy):
				_anchors, locked_set = _lock_stage2_l7_anchors_in_tx(scrambled, own1, t0)
		self.assertEqual(direct_locks, expected_seq_1)
		self.assertEqual(locked_set, set(expected_up) | {own1})

	# ------------------------------------------------------------------
	# Test 17 (A1 Case 4): Concurrent dependency evaluation and registration + TOCTOU elimination
	# ------------------------------------------------------------------
	def test_17_a1_concurrent_dependency_evaluation_and_registration(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 10, 30, 0)

		# Subcase A: 3 concurrent MariaDB connections:
		#   - T1 evaluates ev_eval (depends on U1 satisfied + U2 pending)
		#   - T2 registers missing dependency U2 for ev_reg
		#   - T3 satisfies U2 via satisfy_anchor_in_tx
		br1 = self._register_branch("T17_1")
		br2 = self._register_branch("T17_2")
		u1_name = f"P22A1-{self._run_tag}-U1"
		u2_name = f"P22A1-{self._run_tag}-U2"
		u1_key = make_anchor_doc_key("Customer", u1_name)
		u2_key = make_anchor_doc_key("Customer", u2_name)
		self._anchor_keys.extend([u1_key, u2_key])

		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dep_anchor` (
				`doc_key`, `stage2_done`, `processed`,
				`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
			)
			VALUES (%s, 1, 1, NULL, 0, %s)
			""",
			(u1_key, t0),
		)

		ev_eval, _ = self._insert_event(
			branch_id=br1, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-EV1"
		)
		self._add_dep(event_id=ev_eval, branch_id=br1, depends_on_doctype="Customer", depends_on_name=u1_name)
		self._add_dep(event_id=ev_eval, branch_id=br1, depends_on_doctype="Customer", depends_on_name=u2_name)

		ev_reg, _ = self._insert_event(
			branch_id=br2, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-EV2"
		)
		self._add_dep(event_id=ev_reg, branch_id=br2, depends_on_doctype="Customer", depends_on_name=u1_name)
		frappe.db.commit()

		w1 = self._new_worker_id("T17_W1")
		w2 = self._new_worker_id("T17_W2")
		b1 = claim_next_stage2_batch(worker_id=w1, batch_size=5, now=t0, branch_ids=[br1])
		b2 = claim_next_stage2_batch(worker_id=w2, batch_size=5, now=t0, branch_ids=[br2])
		self.assertEqual([e.event_id for e in b1.events], [ev_eval])
		self.assertEqual([e.event_id for e in b2.events], [ev_reg])

		barrier = threading.Barrier(3)
		errors: list[tuple[str, BaseException]] = []
		outcomes: dict[str, object] = {}

		def _eval_thread() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					outcomes["eval"] = evaluate_claimed_event_dependencies_in_tx(
						ev_eval,
						worker_id=w1,
						claim_token=b1.claim_token,
						expected_fence_version=b1.events[0].fence_version,
						now=t0 + timedelta(seconds=1),
					)
			except BaseException as exc:
				errors.append(("eval", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _reg_thread() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				outcomes["reg"] = register_missing_dependency_and_defer(
					ev_reg,
					worker_id=w2,
					claim_token=b2.claim_token,
					expected_fence_version=b2.events[0].fence_version,
					depends_on_doctype="Customer",
					depends_on_name=u2_name,
					now=t0 + timedelta(seconds=1),
				)
			except BaseException as exc:
				errors.append(("reg", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _sat_thread() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					satisfy_anchor_in_tx(
						"Customer",
						u2_name,
						branch_id=br1,
						stage="STAGE2",
						now=t0 + timedelta(seconds=1),
					)
			except BaseException as exc:
				errors.append(("sat", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		threads = [
			threading.Thread(target=_eval_thread),
			threading.Thread(target=_reg_thread),
			threading.Thread(target=_sat_thread),
		]
		for t in threads:
			t.start()
		for t in threads:
			t.join(timeout=30)

		release_stage2_worker_lease(w1, b1.claim_token)
		release_stage2_worker_lease(w2, b2.claim_token)

		self.assertEqual(errors, [], f"Subcase A concurrent eval/reg/sat errors: {errors}")
		self.assertIn(outcomes["eval"].outcome, ("READY", "DEFERRED_UNMET"))
		self.assertIn(outcomes["reg"].outcome, ("READY", "DEFERRED_UNMET"))

		# After draining recompute, BOTH events MUST have 0 unmet stage2 deps regardless of thread interleaving
		drain_dependency_recompute_batch(limit=20, event_ids_filter=[ev_eval, ev_reg])
		frappe.db.rollback()
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_eval, "unmet_stage2_deps")), 0)
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_reg, "unmet_stage2_deps")), 0)

		# Subcase B: Deterministic REPEATABLE READ TOCTOU elimination proof.
		# T1 holds X-lock marking U_DEAD as dead-lettered; T2 starts its tx BEFORE T1 commits
		# (so T2's non-locking REPEATABLE READ snapshot sees U_DEAD as NOT dead-lettered), then
		# T2 runs evaluate_claimed_event_dependencies_in_tx -> locking read sees committed DLQ,
		# materializes own_key in L7 BEFORE L8, and transitions ev_toctou to BLOCKED_BY_DEPENDENCY.
		br_t = self._register_branch("T17_TOCTOU")
		u_dead_name = f"P22A1-{self._run_tag}-TOCTOU-OPEN"
		u_dead_key = make_anchor_doc_key("POS Opening Entry", u_dead_name)
		self._anchor_keys.append(u_dead_key)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dep_anchor` (
				`doc_key`, `stage2_done`, `processed`,
				`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
			)
			VALUES (%s, 0, 0, NULL, 0, %s)
			""",
			(u_dead_key, t0),
		)
		ev_toctou, inv_toctou = self._insert_event(
			branch_id=br_t, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-TOCTOU-INV"
		)
		own_toctou_key = make_anchor_doc_key("POS Invoice", inv_toctou)
		self._add_dep(event_id=ev_toctou, branch_id=br_t, depends_on_doctype="POS Opening Entry", depends_on_name=u_dead_name)
		frappe.db.commit()

		wt = self._new_worker_id("T17_WT")
		bt = claim_next_stage2_batch(worker_id=wt, batch_size=5, now=t0, branch_ids=[br_t])
		self.assertEqual([e.event_id for e in bt.events], [ev_toctou])

		u_dead_xlocked = threading.Event()
		t2_snapshot_taken = threading.Event()
		toctou_errors: list[tuple[str, BaseException]] = []
		toctou_state: dict[str, object] = {}

		def _t1_dead_letter() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					mark_anchor_dead_letter_in_tx(
						"POS Opening Entry",
						u_dead_name,
						dead_letter_event_id=f"DLQ-{self._run_tag}",
						now=t0 + timedelta(seconds=2),
					)
					u_dead_xlocked.set()
					self.assertTrue(t2_snapshot_taken.wait(timeout=15))
			except BaseException as exc:
				u_dead_xlocked.set()
				toctou_errors.append(("t1_dlq", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _t2_eval_under_stale_snapshot() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(u_dead_xlocked.wait(timeout=15))
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					# Establish REPEATABLE READ snapshot BEFORE T1 commits U_DEAD
					snap = frappe.db.sql(
						"SELECT `own_dead_letter_event_id` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
						(u_dead_key,),
					)
					toctou_state["snapshot_dlq"] = snap[0][0] if snap else None
					t2_snapshot_taken.set()
					# Locking read inside _lock_stage2_l7_anchors_in_tx waits for T1 commit and sees DLQ!
					toctou_state["eval_res"] = evaluate_claimed_event_dependencies_in_tx(
						ev_toctou,
						worker_id=wt,
						claim_token=bt.claim_token,
						expected_fence_version=bt.events[0].fence_version,
						now=t0 + timedelta(seconds=2),
					)
			except BaseException as exc:
				t2_snapshot_taken.set()
				toctou_errors.append(("t2_eval", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		tt1 = threading.Thread(target=_t1_dead_letter)
		tt2 = threading.Thread(target=_t2_eval_under_stale_snapshot)
		tt1.start()
		tt2.start()
		tt1.join(timeout=30)
		tt2.join(timeout=30)
		release_stage2_worker_lease(wt, bt.claim_token)

		self.assertEqual(toctou_errors, [], f"TOCTOU test errors: {toctou_errors}")
		# Prove T2's non-locking snapshot really was stale (None), yet locking evaluation caught DLQ cleanly!
		self.assertIsNone(toctou_state["snapshot_dlq"])
		self.assertEqual(toctou_state["eval_res"].outcome, "BLOCKED_PERMANENT")
		self.assertEqual(toctou_state["eval_res"].new_inbox_status, "BLOCKED_BY_DEPENDENCY")

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_toctou, "status"), "BLOCKED_BY_DEPENDENCY")
		self.assertEqual(
			int(
				frappe.db.sql(
					"SELECT `blocked_by_upstream` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
					(own_toctou_key,),
				)[0][0]
			),
			1,
		)

	# ------------------------------------------------------------------
	# Test 18 (A1 Case 5): Forced transaction rollback leaves zero partial L8/L7/L10 state
	# ------------------------------------------------------------------
	def test_18_a1_forced_rollback_leaves_no_partial_l8_dependency_state(self) -> None:
		t0 = datetime(2026, 12, 4, 10, 40, 0)
		br = self._register_branch("T18")

		# Subcase A: Failure injected AFTER L8 INSERT IGNORE during normal deferral
		ev_a, inv_a = self._insert_event(
			branch_id=br, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-RB-A"
		)
		frappe.db.commit()

		w_a = self._new_worker_id("T18_WA")
		ba = claim_next_stage2_batch(worker_id=w_a, batch_size=5, now=t0, branch_ids=[br])
		self.assertEqual([e.event_id for e in ba.events], [ev_a])
		orig_fence_a = ba.events[0].fence_version

		with patch(
			"jk_sync.sync.dependencies.evaluate_claimed_event_dependencies_in_tx",
			side_effect=RuntimeError("Injected post-L8 evaluation crash"),
		):
			with self.assertRaises(RuntimeError):
				register_missing_dependency_and_defer(
					ev_a,
					worker_id=w_a,
					claim_token=ba.claim_token,
					expected_fence_version=orig_fence_a,
					depends_on_doctype="POS Opening Entry",
					depends_on_name=f"P22A1-{self._run_tag}-MISSING-OPEN-A",
					now=t0 + timedelta(seconds=1),
				)

		frappe.db.rollback()
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s", (ev_a,))[0][0],
			0,
		)
		row_a = frappe.db.get_value(
			"Branch Sync Inbox", ev_a, ["status", "fence_version", "unmet_stage2_deps", "locked_by"], as_dict=True
		)
		self.assertEqual(row_a["status"], "STAGE2_PROCESSING")
		self.assertEqual(int(row_a["fence_version"]), orig_fence_a)
		self.assertEqual(int(row_a["unmet_stage2_deps"]), 0)
		self.assertEqual(row_a["locked_by"], w_a)
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
				(make_anchor_doc_key("POS Invoice", inv_a),),
			)[0][0],
			0,
		)
		release_stage2_worker_lease(w_a, ba.claim_token)

		# Subcase B: Failure injected at L10 enqueue AFTER own_key materialization & L8 INSERT on dead-lettered upstream
		dead_open = f"P22A1-{self._run_tag}-DEAD-RB"
		dead_key = make_anchor_doc_key("POS Opening Entry", dead_open)
		self._anchor_keys.append(dead_key)
		frappe.db.sql(
			"""
			INSERT INTO `jk_sync_dep_anchor` (
				`doc_key`, `stage2_done`, `processed`,
				`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
			)
			VALUES (%s, 0, 0, %s, 0, %s)
			""",
			(dead_key, f"DLQ-RB-{self._run_tag}", t0),
		)
		br_b = self._register_branch("T18_B")
		ev_b, inv_b = self._insert_event(
			branch_id=br_b, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-RB-B"
		)
		frappe.db.commit()

		w_b = self._new_worker_id("T18_WB")
		bb = claim_next_stage2_batch(worker_id=w_b, batch_size=5, now=t0, branch_ids=[br_b])
		orig_fence_b = bb.events[0].fence_version

		with patch(
			"jk_sync.sync.dependencies._enqueue_dlq_propagation_in_tx",
			side_effect=RuntimeError("Injected L10 rollback crash"),
		):
			with self.assertRaises(RuntimeError):
				register_missing_dependency_and_defer(
					ev_b,
					worker_id=w_b,
					claim_token=bb.claim_token,
					expected_fence_version=orig_fence_b,
					depends_on_doctype="POS Opening Entry",
					depends_on_name=dead_open,
					now=t0 + timedelta(seconds=1),
				)

		frappe.db.rollback()
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s", (ev_b,))[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
				(make_anchor_doc_key("POS Invoice", inv_b),),
			)[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` = %s", (inv_b,))[0][0],
			0,
		)
		row_b = frappe.db.get_value(
			"Branch Sync Inbox", ev_b, ["status", "fence_version", "locked_by"], as_dict=True
		)
		self.assertEqual(row_b["status"], "STAGE2_PROCESSING")
		self.assertEqual(int(row_b["fence_version"]), orig_fence_b)
		self.assertEqual(row_b["locked_by"], w_b)
		release_stage2_worker_lease(w_b, bb.claim_token)

	# ------------------------------------------------------------------
	# Test 19 (A1 Case 6): Fencing loss during dependency registration and evaluation
	# ------------------------------------------------------------------
	def test_19_a1_fencing_loss_during_dependency_registration_and_evaluation(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 10, 50, 0)

		# Subcase A: Sequential lease loss -> recovery -> reclaim by Worker 2 -> stale Worker 1 rejected
		br_a = self._register_branch("T19_A")
		ev_a, inv_a = self._insert_event(
			branch_id=br_a, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-FN-A"
		)
		frappe.db.commit()

		w1 = self._new_worker_id("T19_W1")
		b1 = claim_next_stage2_batch(worker_id=w1, batch_size=5, lease_ttl_seconds=10, now=t0, branch_ids=[br_a])
		self.assertEqual([e.event_id for e in b1.events], [ev_a])

		t_exp = t0 + timedelta(seconds=20)
		recover_expired_stage2_inbox_leases(now=t_exp, branch_ids=[br_a])
		w2 = self._new_worker_id("T19_W2")
		b2 = claim_next_stage2_batch(
			worker_id=w2, batch_size=5, lease_ttl_seconds=300, now=t_exp + timedelta(seconds=1), branch_ids=[br_a]
		)
		self.assertEqual([e.event_id for e in b2.events], [ev_a])
		b2_fence = b2.events[0].fence_version

		# Stale Worker 1 attempts register_missing_dependency_and_defer -> MUST raise FencingLostError!
		with self.assertRaises(FencingLostError):
			register_missing_dependency_and_defer(
				ev_a,
				worker_id=w1,
				claim_token=b1.claim_token,
				expected_fence_version=b1.events[0].fence_version,
				depends_on_doctype="POS Opening Entry",
				depends_on_name=f"P22A1-{self._run_tag}-STALE-OPEN",
				now=t_exp + timedelta(seconds=2),
			)

		# Stale Worker 1 attempts evaluate_claimed_event_dependencies_in_tx -> MUST raise FencingLostError!
		with self.assertRaises(FencingLostError):
			with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
				evaluate_claimed_event_dependencies_in_tx(
					ev_a,
					worker_id=w1,
					claim_token=b1.claim_token,
					expected_fence_version=b1.events[0].fence_version,
					now=t_exp + timedelta(seconds=2),
				)

		frappe.db.rollback()
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s", (ev_a,))[0][0],
			0,
		)
		row_a = frappe.db.get_value(
			"Branch Sync Inbox",
			ev_a,
			["status", "locked_by", "claim_token", "fence_version", "unmet_stage2_deps"],
			as_dict=True,
		)
		self.assertEqual(row_a["status"], "STAGE2_PROCESSING")
		self.assertEqual(row_a["locked_by"], w2)
		self.assertEqual(row_a["claim_token"], b2.claim_token)
		self.assertEqual(int(row_a["fence_version"]), b2_fence)
		self.assertEqual(int(row_a["unmet_stage2_deps"]), 0)
		release_stage2_worker_lease(w2, b2.claim_token)

		# Subcase B: Real 2-connection concurrent race between lease expiry recovery+reclaim and stale registration
		br_b = self._register_branch("T19_B")
		ev_b, _ = self._insert_event(
			branch_id=br_b, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-FN-B"
		)
		frappe.db.commit()

		w_stale = self._new_worker_id("T19_STALE")
		w_new = self._new_worker_id("T19_NEW")
		b_stale = claim_next_stage2_batch(
			worker_id=w_stale, batch_size=5, lease_ttl_seconds=10, now=t0, branch_ids=[br_b]
		)
		self.assertEqual([e.event_id for e in b_stale.events], [ev_b])

		barrier = threading.Barrier(2)
		stale_done = threading.Event()
		stale_exc: list[BaseException] = []
		new_batch_holder: list[object] = []
		unexpected_errors: list[tuple[str, BaseException]] = []

		def _recover_and_reclaim() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				rec = recover_expired_stage2_inbox_leases(now=t_exp, branch_ids=[br_b])
				if not rec:
					# If stale worker momentarily held FOR UPDATE on ev_b before failing fencing,
					# SKIP LOCKED skipped ev_b; wait deterministically for stale rollback then recover.
					self.assertTrue(stale_done.wait(timeout=15))
					rec = recover_expired_stage2_inbox_leases(now=t_exp, branch_ids=[br_b])
				self.assertEqual(len(rec), 1)
				nb = claim_next_stage2_batch(
					worker_id=w_new, batch_size=5, lease_ttl_seconds=300, now=t_exp + timedelta(seconds=1), branch_ids=[br_b]
				)
				new_batch_holder.append(nb)
			except BaseException as exc:
				unexpected_errors.append(("reclaim", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _stale_register() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				barrier.wait(timeout=15)
				register_missing_dependency_and_defer(
					ev_b,
					worker_id=w_stale,
					claim_token=b_stale.claim_token,
					expected_fence_version=b_stale.events[0].fence_version,
					depends_on_doctype="POS Opening Entry",
					depends_on_name=f"P22A1-{self._run_tag}-CONC-STALE-OPEN",
					now=t_exp,
				)
			except FencingLostError as exc:
				stale_exc.append(exc)
			except BaseException as exc:
				unexpected_errors.append(("stale", exc))
			finally:
				stale_done.set()
				try:
					frappe.destroy()
				except Exception:
					pass

		t_rec = threading.Thread(target=_recover_and_reclaim)
		t_st = threading.Thread(target=_stale_register)
		t_rec.start()
		t_st.start()
		t_rec.join(timeout=30)
		t_st.join(timeout=30)

		self.assertEqual(unexpected_errors, [], f"Concurrent fencing test errors: {unexpected_errors}")
		self.assertEqual(len(stale_exc), 1, "Stale worker MUST fail with FencingLostError")
		self.assertEqual(len(new_batch_holder), 1)
		nb = new_batch_holder[0]
		self.assertIsNotNone(nb)
		self.assertEqual([e.event_id for e in nb.events], [ev_b])

		frappe.db.rollback()
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s", (ev_b,))[0][0],
			0,
		)
		row_b = frappe.db.get_value(
			"Branch Sync Inbox", ev_b, ["status", "locked_by", "claim_token", "fence_version"], as_dict=True
		)
		self.assertEqual(row_b["status"], "STAGE2_PROCESSING")
		self.assertEqual(row_b["locked_by"], w_new)
		self.assertEqual(row_b["claim_token"], nb.claim_token)
		self.assertEqual(int(row_b["fence_version"]), nb.events[0].fence_version)
		release_stage2_worker_lease(w_new, nb.claim_token)

	# ------------------------------------------------------------------
	# Test 20 (A1 Case 7): Real MariaDB Error 1213 deadlock classification & retry recovery
	# ------------------------------------------------------------------
	def test_20_a1_real_mariadb_deadlock_1213_detection_and_retry_behavior(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 4, 11, 0, 0)

		# Step 1: Deterministically induce a genuine MariaDB InnoDB Error 1213 deadlock via two
		# separate connections acquiring opposite FOR UPDATE locks on two disposable L7 anchor rows.
		dl_a = make_anchor_doc_key("POS Invoice", f"P22A1-{self._run_tag}-DL-A")
		dl_b = make_anchor_doc_key("POS Invoice", f"P22A1-{self._run_tag}-DL-B")
		self._anchor_keys.extend([dl_a, dl_b])
		for dk in (dl_a, dl_b):
			frappe.db.sql(
				"""
				INSERT INTO `jk_sync_dep_anchor` (
					`doc_key`, `stage2_done`, `processed`,
					`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
				)
				VALUES (%s, 0, 0, NULL, 0, %s)
				""",
				(dk, t0),
			)
		frappe.db.commit()

		barrier = threading.Barrier(2)
		deadlocks: list[BaseException] = []
		committed: list[str] = []
		other_errors: list[tuple[str, BaseException]] = []

		def _induce_opposite_lock(label: str, first_key: str, second_key: str) -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					frappe.db.sql(
						"SELECT `doc_key` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s FOR UPDATE",
						(first_key,),
					)
					barrier.wait(timeout=15)
					frappe.db.sql(
						"SELECT `doc_key` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s FOR UPDATE",
						(second_key,),
					)
				committed.append(label)
			except frappe.QueryDeadlockError as exc:
				deadlocks.append(exc)
			except BaseException as exc:
				# Raw pymysql OperationalError(1213, ...) if not wrapped by Frappe
				if exc.args and exc.args[0] == 1213:
					deadlocks.append(exc)
				else:
					other_errors.append((label, exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t1 = threading.Thread(target=_induce_opposite_lock, args=("T1", dl_a, dl_b))
		t2 = threading.Thread(target=_induce_opposite_lock, args=("T2", dl_b, dl_a))
		t1.start()
		t2.start()
		t1.join(timeout=30)
		t2.join(timeout=30)

		self.assertEqual(other_errors, [], f"Unexpected non-deadlock errors: {other_errors}")
		self.assertEqual(len(deadlocks), 1, f"Expected exactly 1 real MariaDB 1213 deadlock, got {deadlocks}")
		self.assertEqual(len(committed), 1, f"Expected exactly 1 surviving tx, got {committed}")
		real_deadlock_exc = deadlocks[0]

		# Step 2: Verify Stage 2 failure classifier & fenced retry handler on the real MariaDB 1213 exception
		cls = classify_stage2_failure(real_deadlock_exc)
		self.assertEqual(cls.disposition, DISPOSITION_RETRYABLE)
		self.assertEqual(cls.category, "DB_DEADLOCK")
		self.assertEqual(cls.error_code, "DB_DEADLOCK")
		self.assertFalse(cls.abort_worker_pass)

		br = self._register_branch("T20")
		ev_id, inv_name = self._insert_event(
			branch_id=br, branch_seq_id=1, source_doctype="POS Invoice", source_docname=f"P22A1-{self._run_tag}-DL-INV"
		)
		frappe.db.commit()

		w1 = self._new_worker_id("T20_W1")
		b1 = claim_next_stage2_batch(worker_id=w1, batch_size=5, now=t0, branch_ids=[br])
		self.assertEqual([e.event_id for e in b1.events], [ev_id])

		fail_res = handle_claimed_stage2_event_failure(
			ev_id,
			real_deadlock_exc,
			worker_id=w1,
			claim_token=b1.claim_token,
			expected_fence_version=b1.events[0].fence_version,
			now=t0 + timedelta(seconds=1),
		)
		release_stage2_worker_lease(w1, b1.claim_token)

		self.assertEqual(fail_res.outcome, "RETRY_SCHEDULED")
		self.assertEqual(fail_res.new_inbox_status, "STAGE2_RETRY_WAIT")
		self.assertEqual(fail_res.retry_count, 1)
		self.assertIsNotNone(fail_res.next_retry_at)
		self.assertFalse(fail_res.dlq_propagation_enqueued)

		frappe.db.rollback()
		# No poisoned anchor or L10 propagation from transient deadlock retry
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s",
				(make_anchor_doc_key("POS Invoice", inv_name),),
			)[0][0],
			0,
		)
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_docname` = %s", (inv_name,))[0][0],
			0,
		)

		# Step 3: After next_retry_at elapses, event is cleanly reclaimed and dependency registration succeeds
		t_retry = fail_res.next_retry_at + timedelta(seconds=1)
		w2 = self._new_worker_id("T20_W2")
		b2 = claim_next_stage2_batch(worker_id=w2, batch_size=5, now=t_retry, branch_ids=[br])
		self.assertIsNotNone(b2)
		self.assertEqual([e.event_id for e in b2.events], [ev_id])

		dep_res = register_missing_dependency_and_defer(
			ev_id,
			worker_id=w2,
			claim_token=b2.claim_token,
			expected_fence_version=b2.events[0].fence_version,
			depends_on_doctype="POS Opening Entry",
			depends_on_name=f"P22A1-{self._run_tag}-DL-OPEN",
			now=t_retry + timedelta(seconds=1),
		)
		release_stage2_worker_lease(w2, b2.claim_token)

		self.assertEqual(dep_res.outcome, "DEFERRED_UNMET")
		self.assertEqual(dep_res.new_inbox_status, "RECEIVED")
		self.assertEqual(dep_res.unmet_stage2_deps, 1)
		frappe.db.rollback()
		self.assertEqual(
			frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dependency` WHERE `event_id` = %s", (ev_id,))[0][0],
			1,
		)

	# ------------------------------------------------------------------
	# Test 21 (Phase F Part A): Concurrent DLQ propagation enqueueing —
	# different roots (zero 1213 deadlock), duplicate roots (1 PENDING row),
	# and rollback atomicity
	# ------------------------------------------------------------------
	def test_21_phase_f_concurrent_dlq_enqueue_different_duplicate_and_rollback(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		ts = datetime(2026, 12, 5, 1, 0, 0)

		diff_roots = [f"P22F-{self._run_tag}-DIFF-{i}" for i in range(4)]
		same_root = f"P22F-{self._run_tag}-SAME-1"
		rb_root = f"P22F-{self._run_tag}-RB-1"
		for rn in diff_roots + [same_root, rb_root]:
			self._dlq_roots.append(("POS Invoice", rn))

		def _run_parallel_enqueues(root_names: list[str]) -> tuple[list[tuple[int, str, bool]], list[tuple[int, BaseException]]]:
			barrier = threading.Barrier(len(root_names))
			res_list: list[tuple[int, str, bool]] = []
			err_list: list[tuple[int, BaseException]] = []
			lock = threading.Lock()

			def _worker(slot: int, docname: str) -> None:
				try:
					frappe.init(site=site_name, sites_path=sites_path)
					frappe.connect()
					barrier.wait(timeout=15)
					with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
						enq = _enqueue_dlq_propagation_in_tx(
							action="BLOCK",
							root_doctype="POS Invoice",
							root_docname=docname,
							now=ts,
						)
					with lock:
						res_list.append((slot, docname, bool(enq)))
				except BaseException as exc:
					with lock:
						err_list.append((slot, exc))
				finally:
					try:
						frappe.destroy()
					except Exception:
						pass

			threads = [threading.Thread(target=_worker, args=(i, rn)) for i, rn in enumerate(root_names)]
			for t in threads:
				t.start()
			for t in threads:
				t.join(timeout=30)
			return res_list, err_list

		# Subcase A: 4 concurrent different roots on an empty jk_sync_dlq_propagation table
		res_diff, err_diff = _run_parallel_enqueues(diff_roots)
		self.assertEqual(err_diff, [], f"Concurrent different-root DLQ enqueue errors: {err_diff}")
		self.assertEqual(len(res_diff), 4)
		self.assertTrue(all(enq is True for _, _, enq in res_diff))

		# Subcase B: 4 concurrent identical roots -> exactly 1 PENDING row, zero deadlocks, zero duplicates
		res_same, err_same = _run_parallel_enqueues([same_root] * 4)
		self.assertEqual(err_same, [], f"Concurrent duplicate-root DLQ enqueue errors: {err_same}")
		self.assertEqual(len(res_same), 4)
		self.assertEqual(sum(1 for _, _, enq in res_same if enq), 1)
		self.assertEqual(sum(1 for _, _, enq in res_same if not enq), 3)

		frappe.db.rollback()
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = 'POS Invoice' AND `root_docname` IN %s AND `status` = 'PENDING'",
				(tuple(diff_roots),),
			)[0][0],
			4,
		)
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = 'POS Invoice' AND `root_docname` = %s AND `status` = 'PENDING'",
				(same_root,),
			)[0][0],
			1,
		)

		# Subcase C: Rollback atomicity — Conn 1 enqueues then rolls back; Conn 2 waiting on L10 mutex
		# must wake up, see 0 committed PENDING rows, and enqueue cleanly.
		c1_enqueued = threading.Event()
		c2_started = threading.Event()
		c1_errors: list[BaseException] = []
		c2_result: list[bool] = []
		c2_errors: list[BaseException] = []

		def _conn1_rollback() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				try:
					with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
						enq = _enqueue_dlq_propagation_in_tx(
							action="BLOCK",
							root_doctype="POS Invoice",
							root_docname=rb_root,
							now=ts,
						)
						self.assertTrue(enq)
						c1_enqueued.set()
						c2_started.wait(timeout=15)
						time.sleep(0.15)
						raise RuntimeError("Simulated rollback after DLQ enqueue")
				except RuntimeError:
					pass
			except BaseException as exc:
				c1_enqueued.set()
				c1_errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _conn2_enqueue_after_rollback() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(c1_enqueued.wait(timeout=15))
				c2_started.set()
				with strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True):
					enq = _enqueue_dlq_propagation_in_tx(
						action="BLOCK",
						root_doctype="POS Invoice",
						root_docname=rb_root,
						now=ts,
					)
					c2_result.append(bool(enq))
			except BaseException as exc:
				c2_started.set()
				c2_errors.append(exc)
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		tc1 = threading.Thread(target=_conn1_rollback)
		tc2 = threading.Thread(target=_conn2_enqueue_after_rollback)
		tc1.start()
		tc2.start()
		tc1.join(timeout=30)
		tc2.join(timeout=30)

		self.assertEqual(c1_errors, [])
		self.assertEqual(c2_errors, [])
		self.assertEqual(c2_result, [True])

		frappe.db.rollback()
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = 'POS Invoice' AND `root_docname` = %s AND `status` = 'PENDING'",
				(rb_root,),
			)[0][0],
			1,
		)

	# ------------------------------------------------------------------
	# Test 22 (Phase F Part B — U10): Hardened reopen_dead_letter_event_and_enqueue_unblock
	# (USE INDEX PRIMARY) does not block concurrent Stage 1 INSERT or A2 claim while open
	# ------------------------------------------------------------------
	def test_22_phase_f_u10_reopen_dlq_does_not_block_stage1_insert_or_a2_claim(self) -> None:
		site_name = frappe.local.site
		sites_path = os.path.abspath(frappe.local.sites_path)
		t0 = datetime(2026, 12, 5, 1, 10, 0)
		t_reopen = t0 + timedelta(seconds=10)

		br = self._register_branch("PHF_U10")
		dlq_doc = f"P22F-{self._run_tag}-U10-DOC1"
		self._anchor_keys.append(make_anchor_doc_key("POS Invoice", dlq_doc))
		self._dlq_roots.append(("POS Invoice", dlq_doc))

		ev_dlq, _ = self._insert_event(
			branch_id=br,
			branch_seq_id=1,
			source_doctype="POS Invoice",
			source_docname=dlq_doc,
			status="DEAD_LETTER",
		)
		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_dep_anchor` (
				`doc_key`, `stage2_done`, `processed`, `own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
			)
			VALUES (%s, 0, 0, %s, 1, %s)
			""",
			(make_anchor_doc_key("POS Invoice", dlq_doc), ev_dlq, t0),
		)
		ev_ready, _ = self._insert_event(
			branch_id=br,
			branch_seq_id=2,
			source_doctype="POS Invoice",
			source_docname=f"P22F-{self._run_tag}-U10-DOC2",
			status="RECEIVED",
		)
		ev_s1_new = f"P22D-{self._run_tag}-U10-S1"
		self._event_ids.append(ev_s1_new)
		frappe.db.commit()

		u10_tx_open = threading.Event()
		s1_done = threading.Event()
		claim_done = threading.Event()
		captured_u10_sql: list[str] = []
		reopen_res: list[bool] = []
		claim_holder: list[object] = []
		s1_committed_at: list[float] = []
		claim_committed_at: list[float] = []
		u10_committed_at: list[float] = []
		errors: list[tuple[str, BaseException]] = []

		w_claim = self._new_worker_id("PHF_U10_CLAIM")

		def _conn1_reopen_held_open() -> None:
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
							captured_u10_sql.append(q_norm)
							u10_tx_open.set()
							self.assertTrue(
								s1_done.wait(timeout=15),
								"Stage 1 INSERT blocked while U10 reopen tx was open!",
							)
							self.assertTrue(
								claim_done.wait(timeout=15),
								"A2 claim blocked while U10 reopen tx was open!",
							)
					return res

				with patch.object(frappe.local.db, "sql", side_effect=_spy):
					enq = reopen_dead_letter_event_and_enqueue_unblock(ev_dlq, now=t_reopen)
				u10_committed_at.append(time.monotonic())
				reopen_res.append(bool(enq))
			except BaseException as exc:
				u10_tx_open.set()
				errors.append(("conn1_u10", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		def _conn2_stage1_insert() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(u10_tx_open.wait(timeout=15))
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
							'{"doc":{"name":"phf_u10_s1"}}'
						)
						""",
						(ev_s1_new, t_reopen, t_reopen, ev_s1_new, br, f"hash-{ev_s1_new}", f"{br}-DOC-3"),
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

		def _conn3_a2_claim() -> None:
			try:
				frappe.init(site=site_name, sites_path=sites_path)
				frappe.connect()
				self.assertTrue(u10_tx_open.wait(timeout=15))
				frappe.db.sql("SET SESSION innodb_lock_wait_timeout = 2")
				b = claim_next_stage2_batch(
					worker_id=w_claim,
					batch_size=1,
					lease_ttl_seconds=60,
					now=t_reopen,
					purge_expired_leases=False,
					branch_ids=[br],
				)
				claim_holder.append(b)
				claim_committed_at.append(time.monotonic())
				claim_done.set()
			except BaseException as exc:
				claim_done.set()
				errors.append(("conn3_a2_claim", exc))
			finally:
				try:
					frappe.destroy()
				except Exception:
					pass

		t1 = threading.Thread(target=_conn1_reopen_held_open)
		t2 = threading.Thread(target=_conn2_stage1_insert)
		t3 = threading.Thread(target=_conn3_a2_claim)
		t1.start()
		t2.start()
		t3.start()
		t1.join(timeout=30)
		t2.join(timeout=30)
		t3.join(timeout=30)

		if claim_holder and claim_holder[0] is not None:
			release_stage2_worker_lease(w_claim, claim_holder[0].claim_token)

		self.assertEqual(errors, [], f"Concurrent open-U10 errors: {errors}")
		self.assertEqual(reopen_res, [True])
		self.assertEqual(len(claim_holder), 1)
		self.assertIsNotNone(claim_holder[0])
		self.assertEqual([e.event_id for e in claim_holder[0].events], [ev_ready])
		self.assertLess(s1_committed_at[0], u10_committed_at[0])
		self.assertLess(claim_committed_at[0], u10_committed_at[0])

		self.assertEqual(len(captured_u10_sql), 1)
		self.assertIn("UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)", captured_u10_sql[0])
		self.assertIn("WHERE `name` = %s AND `status` = 'DEAD_LETTER'", captured_u10_sql[0])

		frappe.db.rollback()
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_dlq, "status"), "RECEIVED")
		self.assertEqual(int(frappe.db.get_value("Branch Sync Inbox", ev_dlq, "fence_version")), 1)
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_s1_new, "status"), "RECEIVED")
		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_ready, "status"), "STAGE2_PROCESSING")
		self.assertEqual(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dlq_propagation` WHERE `root_doctype` = 'POS Invoice' AND `root_docname` = %s AND `action` = 'UNBLOCK' AND `status` = 'PENDING'",
				(dlq_doc,),
			)[0][0],
			1,
		)
