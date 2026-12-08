"""Phase 2.5 tests: Cloud & Branch operational wiring, dedicated queues, dedup, fallback recovery,
and scheduler overlap locking without blocking parallel workers.
"""

from __future__ import annotations

import json
import os
import threading
import uuid
from datetime import timedelta
from unittest.mock import MagicMock, patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import now_datetime
from frappe.utils.background_jobs import get_queues_timeout

from jk_sync import hooks as jk_hooks
from jk_sync.sync import outbox as outbox_mod
from jk_sync.sync import stage1 as stage1_mod
from jk_sync.sync import stage2_worker as stage2_worker_mod
from jk_sync.sync import stage3_worker as stage3_worker_mod
from jk_sync.sync.runtime_locks import acquire_runtime_lease, release_runtime_lease


class TestPhase25OperationalWiring(FrappeTestCase):
	def setUp(self) -> None:
		self._tag = uuid.uuid4().hex[:8].upper()
		self.branch_id = f"TOW2_{self._tag}"
		self.prefix = f"EVT-OW2-{self._tag}"
		self._created_event_ids: list[str] = []

	def tearDown(self) -> None:
		try:
			frappe.db.rollback()
		except Exception:
			pass
		if self._created_event_ids:
			ph = ", ".join(["%s"] * len(self._created_event_ids))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Inbox` WHERE event_id IN ({ph})", tuple(self._created_event_ids))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Outbox` WHERE name IN ({ph})", tuple(self._created_event_ids))
		frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE branch_id = %s", (self.branch_id,))
		stage3_keys = [
			r[0] for r in frappe.db.sql("SELECT group_key FROM `jk_sync_stage3_group` WHERE branch_id = %s", (self.branch_id,))
		]
		if stage3_keys:
			ph = ", ".join(["%s"] * len(stage3_keys))
			frappe.db.sql(f"DELETE FROM `jk_sync_stage3_group` WHERE group_key IN ({ph})", tuple(stage3_keys))
		frappe.db.sql("DELETE FROM `jk_sync_branch_fairness` WHERE branch_id = %s", (self.branch_id,))
		frappe.db.sql(
			"DELETE FROM `jk_sync_runtime_lock` WHERE lock_name IN (%s, %s, %s)",
			(outbox_mod.SCHEDULER_LOCK_NAME, "stage2_scheduler_fallback", "stage3_scheduler_fallback"),
		)
		frappe.db.commit()
		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0)
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0)

	def test_01_hooks_procfile_and_site_queue_configuration(self) -> None:
		"""Verify hooks cron wiring, Procfile worker queues, and common_site_config.json timeouts."""
		cron_min = jk_hooks.scheduler_events["cron"]["* * * * *"]
		self.assertIn("jk_sync.sync.outbox.process_outbox", cron_min)
		self.assertIn("jk_sync.sync.outbox.scheduled_poll_status_feedback", cron_min)
		self.assertIn("jk_sync.sync.stage2_worker.scheduled_stage2_fallback", cron_min)
		self.assertIn("jk_sync.sync.stage3_worker.scheduled_stage3_fallback", cron_min)
		self.assertIn("jk_sync.sync.monitoring.scheduled_health_check", jk_hooks.scheduler_events["cron"]["*/5 * * * *"])

		bench_root = os.path.abspath(os.path.join(os.path.dirname(frappe.__file__), "..", "..", ".."))
		procfile_text = open(os.path.join(bench_root, "Procfile"), encoding="utf-8").read()
		self.assertIn("worker_jk_sync_stage2:", procfile_text)
		self.assertIn("--queue jk_sync_stage2", procfile_text)
		self.assertIn("worker_jk_sync_stage3:", procfile_text)
		self.assertIn("--queue jk_sync_stage3", procfile_text)

		get_queues_timeout.cache_clear()
		timeouts = get_queues_timeout()
		self.assertIn("jk_sync_stage2", timeouts)
		self.assertIn("jk_sync_stage3", timeouts)
		self.assertEqual(timeouts["jk_sync_stage2"], 180)
		self.assertEqual(timeouts["jk_sync_stage3"], 240)

	def test_02_stage2_and_stage3_two_slot_queue_deduplication(self) -> None:
		"""At most 1 queued follow-up job exists per stage even during repeated trigger bursts."""
		with patch("jk_sync.sync.stage2_worker._is_stage2_cloud_worker_enabled", return_value=True):
			with patch("frappe.utils.background_jobs.get_job_status", return_value="queued"):
				with patch("frappe.enqueue") as mock_enq:
					res = stage2_worker_mod.enqueue_stage2_worker_pass(deduplicate=True, raise_on_error=True)
		self.assertIsNone(res)
		mock_enq.assert_not_called()

		def _slot0_started(jid: str):
			return "started" if jid.endswith(":0") else None

		with patch("jk_sync.sync.stage2_worker._is_stage2_cloud_worker_enabled", return_value=True):
			with patch("frappe.utils.background_jobs.get_job_status", side_effect=_slot0_started):
				with patch("frappe.enqueue", return_value=MagicMock(id="s2-1")) as mock_enq:
					res2 = stage2_worker_mod.enqueue_stage2_worker_pass(deduplicate=True, enqueue_after_commit=True)
		self.assertIsNotNone(res2)
		self.assertEqual(mock_enq.call_args.kwargs["queue"], "jk_sync_stage2")
		self.assertEqual(mock_enq.call_args.kwargs["job_id"], "jk_sync:stage2:dispatch:1")
		self.assertTrue(mock_enq.call_args.kwargs["enqueue_after_commit"])

		with patch("jk_sync.sync.stage3_worker._is_stage3_cloud_worker_enabled", return_value=True):
			with patch("frappe.utils.background_jobs.get_job_status", side_effect=_slot0_started):
				with patch("frappe.enqueue", return_value=MagicMock(id="s3-1")) as mock_enq3:
					res3 = stage3_worker_mod.enqueue_stage3_worker_pass(deduplicate=True, enqueue_after_commit=True)
		self.assertIsNotNone(res3)
		self.assertEqual(mock_enq3.call_args.kwargs["queue"], "jk_sync_stage3")
		self.assertEqual(mock_enq3.call_args.kwargs["job_id"], "jk_sync:stage3:dispatch:1")

	def test_03_stage1_commit_survives_redis_outage_and_fallback_sweeps_inline(self) -> None:
		"""Stage 1 durable accept survives RQ outage; fallback sweeps execute bounded inline recovery."""
		eid = f"{self.prefix}-S1-REDIS-DOWN"
		self._created_event_ids.append(eid)

		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox`
			(name, event_id, payload_hash, branch_id, branch_seq_id, event_type, status, retry_count, fence_version, creation, modified, docstatus, idx)
			VALUES (%s, %s, %s, %s, 1, 'POS Invoice', 'RECEIVED', 0, 0, NOW(), NOW(), 0, 0)
			""",
			(eid, eid, "h-red", self.branch_id),
		)
		frappe.db.commit()

		with patch("jk_sync.sync.stage2_worker.enqueue_stage2_worker_pass", side_effect=ConnectionError("Redis offline")):
			stage1_mod._dispatch_stage2_after_stage1_commit()

		self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "RECEIVED")

		with patch("jk_sync.sync.stage2_worker._is_stage2_cloud_worker_enabled", return_value=True):
			with patch("frappe.utils.background_jobs.get_job_status", side_effect=ConnectionError("Redis down")):
				with patch("jk_sync.sync.stage2_worker.execute_stage2_worker_job", return_value={"claimed_count": 1}) as mock_exec2:
					fb2 = stage2_worker_mod.scheduled_stage2_fallback()
		self.assertFalse(fb2["skipped"])
		self.assertEqual(fb2["inline_fallback"], {"claimed_count": 1})
		mock_exec2.assert_called_once()

		with patch("jk_sync.sync.stage3_worker._is_stage3_cloud_worker_enabled", return_value=True):
			with patch("frappe.utils.background_jobs.get_job_status", side_effect=ConnectionError("Redis down")):
				with patch("jk_sync.sync.stage3_worker.execute_stage3_worker_job", return_value={"claimed_count": 1}) as mock_exec3:
					fb3 = stage3_worker_mod.scheduled_stage3_fallback()
		self.assertFalse(fb3["skipped"])
		self.assertEqual(fb3["inline_fallback"], {"claimed_count": 1})
		mock_exec3.assert_called_once()

	def test_04_outbox_scheduler_overlap_fence_vs_parallel_workers(self) -> None:
		"""Cron overlap skips while active outbox_v2_scheduler lease held, recovers on expiry, allows direct workers."""
		now_dt = now_datetime().replace(microsecond=0)
		lease = acquire_runtime_lease(
			outbox_mod.SCHEDULER_LOCK_NAME,
			"cron-holder-1",
			"tok-cron-1",
			lease_seconds=120,
			now_dt=now_dt,
		)
		self.assertTrue(lease["acquired"])
		try:
			with patch("jk_sync.sync.outbox.is_outbox_v2_enabled", return_value=True):
				skipped = outbox_mod.process_outbox(use_scheduler_lock=True)
			self.assertTrue(skipped["skipped"])
			self.assertEqual(skipped["reason"], "SCHEDULER_LOCK_HELD")

			with patch("jk_sync.sync.outbox.is_outbox_v2_enabled", return_value=True):
				with patch("jk_sync.sync.outbox.run_outbox_v2_pass", return_value={"claimed": 0, "skipped": False}) as mock_pass:
					parallel = outbox_mod.process_outbox(use_scheduler_lock=False)
			self.assertFalse(parallel["skipped"])
			mock_pass.assert_called_once()

			# Simulate crashed cron holder with expired lease -> new cron acquires cleanly
			frappe.db.sql(
				"UPDATE `jk_sync_runtime_lock` SET lease_expires_at = %s WHERE lock_name = %s",
				(now_dt - timedelta(seconds=10), outbox_mod.SCHEDULER_LOCK_NAME),
			)
			frappe.db.commit()
			with patch("jk_sync.sync.outbox.is_outbox_v2_enabled", return_value=True):
				with patch("jk_sync.sync.outbox.run_outbox_v2_pass", return_value={"claimed": 2, "skipped": False}):
					resumed = outbox_mod.process_outbox(use_scheduler_lock=True)
			self.assertEqual(resumed["claimed"], 2)
		finally:
			frappe.db.sql("DELETE FROM `jk_sync_runtime_lock` WHERE lock_name = %s", (outbox_mod.SCHEDULER_LOCK_NAME,))
			frappe.db.commit()

	def test_05_role_isolation_guards_on_branch_and_cloud(self) -> None:
		"""Stage 2/3 fallbacks skip on branch; status poll skips when cloud=1 or v2=0."""
		fb2 = stage2_worker_mod.scheduled_stage2_fallback()
		fb3 = stage3_worker_mod.scheduled_stage3_fallback()
		self.assertTrue(fb2["skipped"])
		self.assertTrue(fb3["skipped"])
		self.assertIsNone(outbox_mod.scheduled_poll_status_feedback())

		with patch("jk_sync.sync.outbox.is_outbox_v2_enabled", return_value=False):
			self.assertIsNone(outbox_mod.scheduled_poll_status_feedback())
