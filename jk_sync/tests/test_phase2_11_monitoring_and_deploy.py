"""Phase 2.11 — Monitoring, Worker Heartbeat, Dashboard API, and Role-Based Deploy Test Suite."""

from __future__ import annotations

import json
import os
import tempfile
import uuid
from datetime import datetime, timedelta
from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import now_datetime

from jk_sync.sync import heartbeat as hb_mod
from jk_sync.sync.dashboard_api import (
	compute_overall_health,
	get_branch_dashboard_data,
	get_cloud_dashboard_data,
	get_sync_event_detail,
)
from jk_sync.sync.deployment import check_supervisor_drift, reconcile_process_config
from jk_sync.sync.heartbeat import (
	WorkerHeartbeatSession,
	collect_monitoring_snapshot,
	emit_worker_heartbeat,
	inspect_worker_health,
	record_metric_bucket,
)
from jk_sync.sync.retention import prune_metrics_buckets


class TestPhase211MonitoringAndDeploy(FrappeTestCase):
	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.db.rollback()

		self.tag = uuid.uuid4().hex[:8].upper()
		self._orig_cfg = {
			f: v
			for f, v in frappe.db.sql(
				"SELECT field, value FROM `tabSingles` WHERE doctype = 'Branch Sync Config'"
			)
		}
		self._created_worker_ids: list[str] = []
		self._created_inbox_names: list[str] = []
		self._created_outbox_names: list[str] = []
		self._created_branches: list[str] = []
		self._bucket_roles_to_clean: list[str] = []

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		frappe.db.rollback()

		for wid in self._created_worker_ids:
			frappe.db.sql("DELETE FROM `jk_sync_worker_heartbeat` WHERE `worker_id` = %s", (wid,))
			hb_mod._delete_redis_heartbeat(wid)
		for nm in self._created_inbox_names:
			frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `name` = %s", (nm,))
		for nm in self._created_outbox_names:
			frappe.db.sql("DELETE FROM `tabBranch Sync Outbox` WHERE `name` = %s", (nm,))
		for bid in self._created_branches:
			frappe.db.sql("DELETE FROM `tabCloud Branch Master` WHERE `branch_id` = %s", (bid,))
		for role in self._bucket_roles_to_clean:
			frappe.db.sql(
				"DELETE FROM `jk_sync_metrics_bucket` WHERE `role` = %s AND `branch_id` LIKE %s",
				(role, f"%{self.tag}%"),
			)

		for f, v in self._orig_cfg.items():
			frappe.db.set_single_value("Branch Sync Config", f, v, update_modified=False)
		frappe.db.commit()

	def _set_cfg(self, **kwargs) -> None:
		for f, v in kwargs.items():
			frappe.db.set_single_value("Branch Sync Config", f, v, update_modified=False)
		frappe.db.commit()

	def _insert_inbox(
		self,
		*,
		branch_id: str,
		seq: int,
		event_type: str = "POS_INVOICE",
		source_doctype: str = "POS Invoice",
		source_docname: str | None = None,
		status: str = "RECEIVED",
		error_category: str | None = None,
		last_error_summary: str | None = None,
		creation: datetime | None = None,
		processed_at: datetime | None = None,
		lease_expires_at: datetime | None = None,
		locked_by: str | None = None,
		payload: str | None = None,
	) -> str:
		ev_id = f"ev-in-{self.tag}-{branch_id}-{seq}"
		name = ev_id
		now_ts = creation or now_datetime()
		docname = source_docname or f"DOC-{self.tag}-{seq}"
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Inbox` (
				`name`, `creation`, `modified`, `modified_by`, `owner`, `docstatus`, `idx`,
				`event_id`, `branch_id`, `branch_seq_id`, `event_type`, `source_doctype`, `source_docname`,
				`status`, `error_category`, `last_error_summary`, `processed_at`, `lease_expires_at`,
				`locked_by`, `payload`, `retry_count`, `fence_version`
			) VALUES (
				%s, %s, %s, 'Administrator', 'Administrator', 0, 0,
				%s, %s, %s, %s, %s, %s,
				%s, %s, %s, %s, %s,
				%s, %s, 0, 1
			)
			""",
			(
				name,
				now_ts,
				now_ts,
				ev_id,
				branch_id,
				seq,
				event_type,
				source_doctype,
				docname,
				status,
				error_category,
				last_error_summary,
				processed_at,
				lease_expires_at,
				locked_by,
				payload or json.dumps({"secret_check": "RAW_PAYLOAD_MUST_NOT_LEAK", "grand_total": 100}),
			),
		)
		frappe.db.commit()
		self._created_inbox_names.append(name)
		return name

	def _insert_outbox(
		self,
		*,
		branch_id: str,
		seq: int,
		event_type: str = "POS_INVOICE",
		source_doctype: str = "POS Invoice",
		source_docname: str | None = None,
		status: str = "PENDING",
		error_category: str | None = None,
		last_error_summary: str | None = None,
		creation: datetime | None = None,
		lease_expires_at: datetime | None = None,
	) -> str:
		max_seq = int(frappe.db.sql("SELECT COALESCE(MAX(`seq_id`), 0) FROM `tabBranch Sync Outbox`")[0][0])
		uniq_seq = max(max_seq + 1, 900000 + int(seq))
		ev_id = f"ev-out-{self.tag}-{uniq_seq}"
		name = ev_id
		now_ts = creation or now_datetime()
		docname = source_docname or f"POS-{self.tag}-{uniq_seq}"
		frappe.db.sql(
			"""
			INSERT INTO `tabBranch Sync Outbox` (
				`name`, `creation`, `modified`, `modified_by`, `owner`, `docstatus`, `idx`,
				`event_id`, `seq_id`, `branch_id`, `event_type`, `source_doctype`, `source_docname`,
				`status`, `error_category`, `last_error_summary`, `lease_expires_at`, `payload`,
				`retry_count`, `fence_version`
			) VALUES (
				%s, %s, %s, 'Administrator', 'Administrator', 0, 0,
				%s, %s, %s, %s, %s, %s,
				%s, %s, %s, %s, %s,
				0, 1
			)
			""",
			(
				name,
				now_ts,
				now_ts,
				ev_id,
				uniq_seq,
				branch_id,
				event_type,
				source_doctype,
				docname,
				status,
				error_category,
				last_error_summary,
				lease_expires_at,
				json.dumps({"secret_check": "OUTBOX_RAW_PAYLOAD_MUST_NOT_LEAK"}),
			),
		)
		frappe.db.commit()
		self._created_outbox_names.append(name)
		return name

	def test_worker_heartbeat_registration_updates_and_redaction(self):
		wid = f"w-reg-{self.tag}"
		self._created_worker_ids.append(wid)
		t0 = now_datetime()

		res = emit_worker_heartbeat(
			worker_id=wid,
			worker_type="STAGE2_WORKER",
			queue_name="jk_sync_stage2",
			role="CLOUD",
			state="BUSY",
			pid=43210,
			node_name="cloud-node-01",
			started_at=t0 - timedelta(seconds=120),
			last_heartbeat_at=t0,
			current_job_id="job-101",
			current_event_id="ev-101",
			current_job_started_at=t0 - timedelta(seconds=3),
			success_count=7,
			failure_count=1,
			last_error="HMAC failure api_secret=SUPER_SECRET_123",
			persist_db=True,
		)
		self.assertEqual(res["worker_id"], wid)

		# Complete job -> transition to IDLE
		emit_worker_heartbeat(
			worker_id=wid,
			worker_type="STAGE2_WORKER",
			queue_name="jk_sync_stage2",
			role="CLOUD",
			state="IDLE",
			pid=43210,
			node_name="cloud-node-01",
			last_heartbeat_at=t0 + timedelta(seconds=2),
			last_completed_job="ev-101",
			last_completed_at=t0 + timedelta(seconds=2),
			success_count=8,
			failure_count=1,
			persist_db=True,
		)

		health = inspect_worker_health("CLOUD", now_dt=t0 + timedelta(seconds=3))
		w = next((x for x in health["workers"] if x["worker_id"] == wid), None)
		self.assertIsNotNone(w)
		self.assertEqual(w["online_status"], "ONLINE")
		self.assertEqual(w["health_status"], "HEALTHY")
		self.assertEqual(w["activity_status"], "IDLE")
		self.assertEqual(w["success_count"], 8)
		self.assertEqual(w["failure_count"], 1)
		self.assertEqual(w["last_completed_job"], "ev-101")
		self.assertNotIn("SUPER_SECRET_123", w["last_error"] or "")

	def test_worker_heartbeat_session_lifecycle(self):
		wid = f"w-sess-{self.tag}"
		self._created_worker_ids.append(wid)
		with WorkerHeartbeatSession(
			worker_type="OUTBOX_SENDER",
			queue_name="scheduled_outbox",
			role="BRANCH",
			worker_id=wid,
			job_id="batch-1",
			interval_seconds=1.0,
			persist_db=True,
		) as hb:
			hb.set_busy(job_id="batch-1", event_id="out-1", persist_db=True)
			hb.record_success("batch-1", count=1)

		health = inspect_worker_health("BRANCH", now_dt=now_datetime())
		w = next((x for x in health["workers"] if x["worker_id"] == wid), None)
		self.assertIsNotNone(w)
		self.assertEqual(w["online_status"], "ONLINE")
		self.assertEqual(w["health_status"], "HEALTHY")
		self.assertEqual(w["activity_status"], "IDLE")
		self.assertGreaterEqual(w["success_count"], 1)

	def test_stale_crash_offline_and_restart_recovery(self):
		self._set_cfg(heartbeat_timeout_seconds=40)
		wid = f"w-stale-{self.tag}"
		self._created_worker_ids.append(wid)
		t0 = now_datetime()

		# Stale heartbeat (between 20s and 40s)
		emit_worker_heartbeat(
			worker_id=wid,
			worker_type="STAGE3_WORKER",
			queue_name="jk_sync_stage3",
			role="CLOUD",
			state="IDLE",
			last_heartbeat_at=t0 - timedelta(seconds=28),
			persist_db=True,
		)
		h1 = inspect_worker_health("CLOUD", now_dt=t0)
		w1 = next(x for x in h1["workers"] if x["worker_id"] == wid)
		self.assertEqual(w1["online_status"], "ONLINE")
		self.assertEqual(w1["health_status"], "STALE")
		self.assertIn("STALE_HEARTBEAT", w1["issues"])

		# Crashed / timed-out heartbeat (>40s)
		emit_worker_heartbeat(
			worker_id=wid,
			worker_type="STAGE3_WORKER",
			queue_name="jk_sync_stage3",
			role="CLOUD",
			state="BUSY",
			current_job_id="stuck-x",
			last_heartbeat_at=t0 - timedelta(seconds=90),
			persist_db=True,
		)
		h2 = inspect_worker_health("CLOUD", now_dt=t0)
		w2 = next(x for x in h2["workers"] if x["worker_id"] == wid)
		self.assertEqual(w2["online_status"], "OFFLINE")
		self.assertEqual(w2["health_status"], "UNHEALTHY")
		self.assertIn("HEARTBEAT_TIMEOUT", w2["issues"])

		# Worker restarts and emits fresh heartbeat -> HEALTHY
		emit_worker_heartbeat(
			worker_id=wid,
			worker_type="STAGE3_WORKER",
			queue_name="jk_sync_stage3",
			role="CLOUD",
			state="IDLE",
			pid=55555,
			last_heartbeat_at=t0,
			persist_db=True,
		)
		h3 = inspect_worker_health("CLOUD", now_dt=t0)
		w3 = next(x for x in h3["workers"] if x["worker_id"] == wid)
		self.assertEqual(w3["online_status"], "ONLINE")
		self.assertEqual(w3["health_status"], "HEALTHY")
		self.assertEqual(w3["issues"], [])

	def test_stuck_job_and_repeated_failures_detected(self):
		self._set_cfg(heartbeat_timeout_seconds=60, long_running_job_threshold_seconds=300)
		t0 = now_datetime()
		w_stuck = f"w-stuck-{self.tag}"
		w_fail = f"w-fail-{self.tag}"
		self._created_worker_ids.extend([w_stuck, w_fail])

		emit_worker_heartbeat(
			worker_id=w_stuck,
			worker_type="STAGE2_WORKER",
			queue_name="jk_sync_stage2",
			role="CLOUD",
			state="BUSY",
			last_heartbeat_at=t0,
			current_job_id="job-hung",
			current_job_started_at=t0 - timedelta(seconds=600),
			persist_db=True,
		)
		emit_worker_heartbeat(
			worker_id=w_fail,
			worker_type="STAGE2_WORKER",
			queue_name="jk_sync_stage2",
			role="CLOUD",
			state="ERROR",
			last_heartbeat_at=t0,
			success_count=1,
			failure_count=7,
			last_error="Repeated ValidationError",
			persist_db=True,
		)

		health = inspect_worker_health("CLOUD", now_dt=t0)
		ws = {x["worker_id"]: x for x in health["workers"]}
		self.assertEqual(ws[w_stuck]["activity_status"], "STUCK")
		self.assertEqual(ws[w_stuck]["health_status"], "UNHEALTHY")
		self.assertIn("STUCK_LONG_RUNNING_JOB", ws[w_stuck]["issues"])

		self.assertEqual(ws[w_fail]["health_status"], "UNHEALTHY")
		self.assertIn("REPEATED_FAILURES", ws[w_fail]["issues"])

		overall = compute_overall_health(
			role="CLOUD",
			sync_v2_enabled=True,
			infra=health["infra"],
			worker_summary=health["summary"],
		)
		self.assertEqual(overall["status"], "CRITICAL")

	def test_worker_alive_but_unable_to_consume_queue(self):
		self._set_cfg(is_cloud=1, sync_v2_enabled=1, heartbeat_timeout_seconds=30)
		wid = f"w-deadconsume-{self.tag}"
		self._created_worker_ids.append(wid)
		now_ts = now_datetime()

		emit_worker_heartbeat(
			worker_id=wid,
			worker_type="STAGE2_WORKER",
			queue_name="jk_sync_stage2",
			role="CLOUD",
			state="IDLE",
			last_heartbeat_at=now_ts,
			persist_db=True,
		)
		# Insert an aged RECEIVED Inbox event while worker stays IDLE with no completion
		br = f"BR_STALL_{self.tag}"
		self._insert_inbox(
			branch_id=br,
			seq=1,
			status="RECEIVED",
			creation=now_ts - timedelta(minutes=10),
		)

		dash = get_cloud_dashboard_data({"branch_id": br})
		self.assertTrue(dash["infrastructure"]["queue_stall_flags"]["jk_sync_stage2"])
		w = next(x for x in dash["workers"]["items"] if x["worker_id"] == wid)
		self.assertEqual(w["health_status"], "UNHEALTHY")
		self.assertIn("UNABLE_TO_CONSUME_QUEUE", w["issues"])
		self.assertEqual(dash["overall_health"]["status"], "CRITICAL")

	def test_redis_and_mariadb_outage_detection(self):
		wid = f"w-infra-{self.tag}"
		self._created_worker_ids.append(wid)
		now_ts = now_datetime()
		emit_worker_heartbeat(
			worker_id=wid,
			worker_type="STAGE2_WORKER",
			queue_name="jk_sync_stage2",
			role="CLOUD",
			state="IDLE",
			last_heartbeat_at=now_ts,
			persist_db=True,
		)

		with patch.object(
			hb_mod,
			"check_redis_and_db_health",
			return_value={"redis_ok": False, "db_ok": True, "redis_latency_ms": None, "db_latency_ms": 1.2, "redis_error": "Connection refused", "db_error": None},
		), patch.object(hb_mod, "_read_live_rq_workers", return_value=([], False)):
			health = inspect_worker_health("CLOUD", now_dt=now_ts)
			w = next(x for x in health["workers"] if x["worker_id"] == wid)
			self.assertFalse(w["redis_ok"])
			self.assertEqual(w["health_status"], "UNHEALTHY")
			self.assertIn("REDIS_UNREACHABLE", w["issues"])
			overall = compute_overall_health(
				role="CLOUD",
				sync_v2_enabled=True,
				infra=health["infra"],
				worker_summary=health["summary"],
			)
			self.assertEqual(overall["status"], "CRITICAL")

		overall_db_down = compute_overall_health(
			role="CLOUD",
			sync_v2_enabled=True,
			infra={"redis_ok": True, "db_ok": False},
			worker_summary={"total": 1, "online": 1, "offline": 0, "stale": 0, "unhealthy": 1, "stuck": 0, "repeatedly_failing": 0, "unable_to_consume": 0},
		)
		self.assertEqual(overall_db_down["status"], "CRITICAL")

	def test_multi_worker_same_queue_tracking(self):
		self._set_cfg(heartbeat_timeout_seconds=45)
		now_ts = now_datetime()
		ids = [f"w-mw1-{self.tag}", f"w-mw2-{self.tag}", f"w-mw3-{self.tag}"]
		self._created_worker_ids.extend(ids)

		emit_worker_heartbeat(worker_id=ids[0], worker_type="STAGE2_WORKER", queue_name="jk_sync_stage2", role="CLOUD", state="BUSY", last_heartbeat_at=now_ts, current_job_id="j1", persist_db=True)
		emit_worker_heartbeat(worker_id=ids[1], worker_type="STAGE2_WORKER", queue_name="jk_sync_stage2", role="CLOUD", state="IDLE", last_heartbeat_at=now_ts, persist_db=True)
		emit_worker_heartbeat(worker_id=ids[2], worker_type="STAGE2_WORKER", queue_name="jk_sync_stage2", role="CLOUD", state="BUSY", last_heartbeat_at=now_ts - timedelta(seconds=120), persist_db=True)

		health = inspect_worker_health("CLOUD", now_dt=now_ts)
		mw = [w for w in health["workers"] if w["worker_id"] in ids]
		self.assertEqual(len(mw), 3)
		by_id = {w["worker_id"]: w for w in mw}
		self.assertEqual(by_id[ids[0]]["activity_status"], "BUSY")
		self.assertEqual(by_id[ids[1]]["activity_status"], "IDLE")
		self.assertEqual(by_id[ids[1]]["health_status"], "HEALTHY")
		self.assertEqual(by_id[ids[2]]["online_status"], "OFFLINE")

	def test_cloud_dashboard_metrics_durations_filtering_and_redaction(self):
		self._set_cfg(is_cloud=1, sync_v2_enabled=1)
		self._bucket_roles_to_clean.append("CLOUD")
		now_ts = now_datetime()
		br_a = f"BRA_{self.tag}"
		br_b = f"BRB_{self.tag}"

		# Processed events with exact durations: 1000ms, 3000ms, 5000ms => avg=3000, median=3000, max=5000
		n1 = self._insert_inbox(branch_id=br_a, seq=1, status="PROCESSED", creation=now_ts - timedelta(seconds=10), processed_at=now_ts - timedelta(seconds=9))
		self._insert_inbox(branch_id=br_a, seq=2, status="PROCESSED", creation=now_ts - timedelta(seconds=20), processed_at=now_ts - timedelta(seconds=17))
		self._insert_inbox(branch_id=br_a, seq=3, status="PROCESSED", creation=now_ts - timedelta(seconds=30), processed_at=now_ts - timedelta(seconds=25))
		self._insert_inbox(branch_id=br_a, seq=4, status="BLOCKED_BY_DEPENDENCY", error_category="DEPENDENCY_WAIT", last_error_summary="Missing parent")
		self._insert_inbox(branch_id=br_a, seq=5, status="DEAD_LETTER", error_category="VALIDATION_ERROR", last_error_summary="Bad tax api_secret=TOP_SECRET")
		self._insert_inbox(branch_id=br_b, seq=1, status="STAGE2_DONE", event_type="PAYMENT_ENTRY", source_doctype="Payment Entry")

		record_metric_bucket(role="CLOUD", branch_id=br_a, event_type="POS_INVOICE", accepted=5, rejected=1, processed=3, dead_letter=1, duration_ms_samples=[1000, 3000, 5000], bucket_dt=now_ts)

		dash = get_cloud_dashboard_data({"branch_id": br_a, "time_range": "1h", "page": 1, "page_size": 5})
		p = dash["processing"]
		self.assertEqual(p["total_received"], 5)
		self.assertEqual(p["processed"], 3)
		self.assertEqual(p["blocked_dependency"], 1)
		self.assertEqual(p["dead_letter"], 1)
		self.assertEqual(p["stage1"]["rejected"], 1)
		self.assertEqual(p["duration_ms"]["sample_count"], 3)
		self.assertAlmostEqual(p["duration_ms"]["avg"], 3000.0, delta=5.0)
		self.assertAlmostEqual(p["duration_ms"]["median"], 3000.0, delta=5.0)
		self.assertAlmostEqual(p["duration_ms"]["max"], 5000.0, delta=5.0)

		self.assertEqual(len(dash["per_branch"]), 1)
		self.assertEqual(dash["per_branch"][0]["branch_id"], br_a)
		self.assertGreaterEqual(len(dash["charts"]["points"]), 1)

		# Secret & raw payload must never appear in dashboard list or drill-down
		for ev in dash["events"]["items"]:
			self.assertNotIn("payload", ev)
			self.assertNotIn("RAW_PAYLOAD_MUST_NOT_LEAK", json.dumps(ev))
			self.assertNotIn("TOP_SECRET", json.dumps(ev))

		dlq_name = next(ev["name"] for ev in dash["events"]["items"] if ev["status"] == "DEAD_LETTER")
		detail = get_sync_event_detail("Branch Sync Inbox", dlq_name)
		self.assertNotIn("payload", detail)
		self.assertNotIn("TOP_SECRET", detail.get("last_error_summary") or "")
		self.assertNotIn("RAW_PAYLOAD_MUST_NOT_LEAK", json.dumps(detail))

		# Filter pagination check
		dash_b = get_cloud_dashboard_data({"branch_id": br_b, "status": "STAGE2_DONE"})
		self.assertEqual(dash_b["events"]["total"], 1)
		self.assertEqual(dash_b["events"]["items"][0]["event_type"], "PAYMENT_ENTRY")
		self.assertIsNotNone(n1)

	def test_branch_dashboard_aggregation_and_filtering(self):
		br = f"BR_LOC_{self.tag}"
		self._set_cfg(is_cloud=0, sync_v2_enabled=1, branch_id=br)
		self._bucket_roles_to_clean.append("BRANCH")
		now_ts = now_datetime()

		wid_send = f"w-out-{self.tag}"
		wid_poll = f"w-poll-{self.tag}"
		self._created_worker_ids.extend([wid_send, wid_poll])
		emit_worker_heartbeat(worker_id=wid_send, worker_type="OUTBOX_SENDER", queue_name="scheduled_outbox", role="BRANCH", state="IDLE", last_heartbeat_at=now_ts, persist_db=True)
		emit_worker_heartbeat(worker_id=wid_poll, worker_type="STATUS_POLLER", queue_name="scheduled_status_poll", role="BRANCH", state="IDLE", last_heartbeat_at=now_ts, persist_db=True)

		self._insert_outbox(branch_id=br, seq=1, status="PENDING", source_doctype="POS Invoice")
		self._insert_outbox(branch_id=br, seq=2, status="RETRY_SEND", error_category="NETWORK_ERROR", last_error_summary="Timeout")
		self._insert_outbox(branch_id=br, seq=3, status="SENT_AWAITING_PROCESSING")
		self._insert_outbox(branch_id=br, seq=4, status="BLOCKED_CLOUD", error_category="DEPENDENCY_WAIT")
		self._insert_outbox(branch_id=br, seq=5, status="DEAD_LETTER_CLOUD", error_category="VALIDATION_ERROR")
		self._insert_outbox(branch_id=br, seq=6, status="PERMANENT_FAILED", error_category="AUTH_ERROR")
		self._insert_outbox(branch_id=br, seq=7, status="PROCESSED", source_doctype="Sales Invoice", event_type="SALES_INVOICE")
		record_metric_bucket(role="BRANCH", branch_id=br, event_type="OUTBOX_BATCH", accepted=2, processed=1, retried=1, failed=1, bucket_dt=now_ts)

		dash = get_branch_dashboard_data({"time_range": "1h"})
		oh = dash["outbox_health"]
		self.assertGreaterEqual(oh["pending"], 1)
		self.assertGreaterEqual(oh["retry_send"], 1)
		self.assertGreaterEqual(oh["sent_awaiting"], 1)
		self.assertGreaterEqual(oh["blocked_cloud"], 1)
		self.assertGreaterEqual(oh["dead_letter_cloud"], 1)
		self.assertGreaterEqual(oh["permanent_failed"], 1)
		self.assertGreaterEqual(oh["processed"], 1)
		self.assertGreaterEqual(dash["local_workers"]["network_errors"], 1)
		self.assertGreaterEqual(dash["local_workers"]["auth_errors"], 1)

		filtered = get_branch_dashboard_data({"source_doctype": "Sales Invoice", "status": "PROCESSED"})
		self.assertGreaterEqual(filtered["events"]["total"], 1)
		for row in filtered["events"]["items"]:
			self.assertEqual(row["source_doctype"], "Sales Invoice")
			self.assertNotIn("payload", row)

	def test_dashboard_permission_enforcement(self):
		# Guest must never access monitoring endpoints or drill-downs
		frappe.set_user("Guest")
		try:
			with self.assertRaises(frappe.PermissionError):
				get_cloud_dashboard_data()
			with self.assertRaises(frappe.PermissionError):
				get_branch_dashboard_data()
			with self.assertRaises(frappe.PermissionError):
				get_sync_event_detail("Branch Sync Inbox", "nonexistent")
		finally:
			frappe.set_user("Administrator")

	def test_role_based_process_config_and_supervisor_drift(self):
		with tempfile.TemporaryDirectory() as tmp:
			common_cfg = os.path.join(tmp, "common_site_config.json")
			procfile = os.path.join(tmp, "Procfile")
			sup_conf = os.path.join(tmp, "supervisor.conf")

			with open(common_cfg, "w") as f:
				json.dump({"db_host": "127.0.0.1"}, f)
			with open(procfile, "w") as f:
				f.write(
					"web: bench serve --port 8000\n"
					"schedule: bench schedule\n"
					"worker_short: bench worker --queue short\n"
				)
			with open(sup_conf, "w") as f:
				f.write(
					"[program:frappe-bench-frappe-web]\n"
					"command=/usr/bin/gunicorn -b 127.0.0.1:8000 -w 2 --threads 4 frappe.app:application\n"
					"directory=/tmp/frappe-bench/sites\n"
					"user=frappe\n\n"
					"[group:frappe-bench-workers]\n"
					"programs=frappe-bench-frappe-schedule,frappe-bench-frappe-short-worker\n"
				)

			# Reconcile as CLOUD (3 stage2, 2 stage3, 4 gunicorn)
			self._set_cfg(stage2_worker_count=3, stage3_worker_count=2, gunicorn_worker_count=4)
			res_cloud = reconcile_process_config(
				bench_path=tmp,
				config_path=common_cfg,
				procfile_path=procfile,
				supervisor_conf_path=sup_conf,
				force_role="CLOUD",
				persist_marker=False,
				skip_dev_preservation_check=True,
			)
			self.assertTrue(res_cloud["common_site_config_updated"])
			self.assertTrue(res_cloud["procfile_updated"])
			self.assertTrue(res_cloud["supervisor_sync_required"])
			self.assertGreaterEqual(len(res_cloud["privileged_commands"]), 1)

			with open(common_cfg) as f:
				cfg_data = json.load(f)
			self.assertIn("jk_sync_stage2", cfg_data["workers"])
			self.assertIn("jk_sync_stage3", cfg_data["workers"])
			self.assertEqual(cfg_data["gunicorn_workers"], 4)
			with open(procfile) as f:
				pf_text = f.read()
			self.assertIn("worker_jk_sync_stage2", pf_text)
			self.assertIn("worker_jk_sync_stage3", pf_text)

			drift_before = check_supervisor_drift(supervisor_conf_path=sup_conf, force_role="CLOUD")
			self.assertFalse(drift_before["in_sync"])
			self.assertTrue(drift_before["supervisor_sync_required"])

			# Simulate operator running `sudo bench setup supervisor` updating supervisor.conf
			with open(sup_conf, "w") as f:
				f.write(
					"[program:frappe-bench-frappe-schedule]\n"
					"command=bench schedule\n\n"
					"[program:frappe-bench-frappe-jk_sync_stage2-worker]\n"
					"command=bench worker --queue jk_sync_stage2\n"
					"numprocs=3\n\n"
					"[program:frappe-bench-frappe-jk_sync_stage3-worker]\n"
					"command=bench worker --queue jk_sync_stage3\n"
					"numprocs=2\n"
				)

			drift_ok = check_supervisor_drift(supervisor_conf_path=sup_conf, force_role="CLOUD")
			self.assertTrue(drift_ok["in_sync"])

			# Re-running CLOUD reconciliation when configs + supervisor match is idempotent
			res_cloud_again = reconcile_process_config(
				bench_path=tmp,
				config_path=common_cfg,
				procfile_path=procfile,
				supervisor_conf_path=sup_conf,
				force_role="CLOUD",
				persist_marker=False,
				skip_dev_preservation_check=True,
			)
			self.assertFalse(res_cloud_again["common_site_config_updated"])
			self.assertFalse(res_cloud_again["procfile_updated"])
			self.assertFalse(res_cloud_again["supervisor_sync_required"])

			# Switching to BRANCH strips Cloud workers cleanly from bench files and flags Supervisor drift
			res_branch = reconcile_process_config(
				bench_path=tmp,
				config_path=common_cfg,
				procfile_path=procfile,
				supervisor_conf_path=sup_conf,
				force_role="BRANCH",
				persist_marker=False,
				skip_dev_preservation_check=True,
			)
			self.assertTrue(res_branch["common_site_config_updated"])
			self.assertTrue(res_branch["procfile_updated"])
			self.assertTrue(res_branch["supervisor_sync_required"])
			with open(common_cfg) as f:
				cfg_b = json.load(f)
			self.assertNotIn("jk_sync_stage2", cfg_b.get("workers", {}))
			with open(procfile) as f:
				pf_b = f.read()
			self.assertNotIn("worker_jk_sync_stage2", pf_b)

	def test_monitoring_snapshot_and_metrics_retention(self):
		self._set_cfg(is_cloud=1, sync_v2_enabled=1, metrics_retention_days=7)
		snap = collect_monitoring_snapshot()
		self.assertEqual(snap["role"], "CLOUD")

		old_ts = now_datetime() - timedelta(days=10)
		rec_id = f"BR_RET_{self.tag}"
		self._bucket_roles_to_clean.append("CLOUD")
		record_metric_bucket(role="CLOUD", branch_id=rec_id, event_type="POS_INVOICE", processed=1, bucket_dt=old_ts)
		pruned = prune_metrics_buckets(retention_days=7)
		self.assertGreaterEqual(pruned["pruned"], 1)

	def test_rq_utc_heartbeats_converted_to_non_utc_site_timezone(self):
		# Simulate Cloud site running in Asia/Tehran (+04:30) while RQ records UTC naive datetimes
		now_utc = datetime.utcnow().replace(microsecond=0)

		class _FakeQueue:
			name = "rq:queue:jk_sync_stage2"

		class _FakeRQWorker:
			name = f"rqfake-{self.tag}"
			queues = [_FakeQueue()]
			hostname = "srv-test"
			pid = 99901
			birth_date = now_utc - timedelta(hours=2)
			last_heartbeat = now_utc - timedelta(seconds=5)
			successful_job_count = 42
			failed_job_count = 0

			def get_state(self):
				return "idle"

			def get_current_job(self):
				return None

		orig_tz = frappe.db.get_single_value("System Settings", "time_zone")
		try:
			frappe.db.set_single_value("System Settings", "time_zone", "Asia/Tehran", update_modified=False)
			frappe.db.commit()
			# Clear system settings cache so get_system_timezone() picks up Asia/Tehran
			if hasattr(frappe.local, "system_settings"):
				delattr(frappe.local, "system_settings")
			frappe.cache.delete_value("system_settings")

			site_now = hb_mod._now_dt()
			with patch("frappe.utils.background_jobs.get_workers", return_value=[_FakeRQWorker()]):
				health = inspect_worker_health("CLOUD", now_dt=site_now)

			w = next((x for x in health["workers"] if x["worker_id"] == f"rq:rqfake-{self.tag}"), None)
			self.assertIsNotNone(w)
			self.assertLessEqual(w["heartbeat_age_seconds"], 15)
			self.assertEqual(w["online_status"], "ONLINE")
			self.assertEqual(w["health_status"], "HEALTHY")
			self.assertEqual(w["activity_status"], "IDLE")
		finally:
			frappe.db.set_single_value("System Settings", "time_zone", orig_tz, update_modified=False)
			frappe.db.commit()
			if hasattr(frappe.local, "system_settings"):
				delattr(frappe.local, "system_settings")
			frappe.cache.delete_value("system_settings")

	def test_ephemeral_worker_ids_stabilized_and_stale_rows_pruned(self):
		self._set_cfg(heartbeat_timeout_seconds=45)
		t0 = now_datetime()

		# 1. Mock running inside an RQ forked job whose parent PID matches the live RQ worker
		class _FakeWorker:
			name = f"parent-rq-{self.tag}"
			pid = os.getppid()

		with patch("rq.get_current_job", return_value=object()), patch(
			"frappe.utils.background_jobs.get_workers", return_value=[_FakeWorker()]
		):
			resolved = hb_mod.resolve_rq_worker_heartbeat_id("STAGE2_RQ", "jk_sync_stage2")
			self.assertEqual(resolved, f"rq:parent-rq-{self.tag}")

		# Outside RQ, ID must be stable without appending child PID
		with patch("rq.get_current_job", return_value=None):
			stable = hb_mod.resolve_rq_worker_heartbeat_id("STAGE2_FALLBACK", "scheduled_stage2_fallback")
			self.assertTrue(stable.endswith(":scheduled_stage2_fallback:STAGE2_FALLBACK"))

		# 2. Seed ephemeral legacy rows + dead row + recent real worker row -> prune removes only expired ephemeral/dead
		eph_1 = f"s2sched-{self.tag}"
		eph_2 = f"srv-test:jk_sync_stage3:STAGE3_RQ:99887"
		recent_real = f"w-recent-{self.tag}"
		self._created_worker_ids.extend([eph_1, eph_2, recent_real])

		emit_worker_heartbeat(worker_id=eph_1, worker_type="STAGE2_FALLBACK", queue_name="scheduled_stage2_fallback", role="CLOUD", state="IDLE", last_heartbeat_at=t0 - timedelta(seconds=120), persist_db=True)
		emit_worker_heartbeat(worker_id=eph_2, worker_type="STAGE3_RQ", queue_name="jk_sync_stage3", role="CLOUD", state="IDLE", last_heartbeat_at=t0 - timedelta(seconds=120), persist_db=True)
		emit_worker_heartbeat(worker_id=recent_real, worker_type="STAGE3_WORKER", queue_name="jk_sync_stage3", role="CLOUD", state="IDLE", last_heartbeat_at=t0 - timedelta(seconds=90), persist_db=True)

		pruned = hb_mod.prune_stale_worker_heartbeats(now_dt=t0)
		self.assertGreaterEqual(pruned, 2)
		remaining = {
			r[0]
			for r in frappe.db.sql(
				"SELECT `worker_id` FROM `jk_sync_worker_heartbeat` WHERE `worker_id` IN %s",
				((eph_1, eph_2, recent_real),),
			)
		}
		self.assertNotIn(eph_1, remaining)
		self.assertNotIn(eph_2, remaining)
		self.assertIn(recent_real, remaining)

	def test_cron_worker_grace_between_60s_ticks(self):
		self._set_cfg(heartbeat_timeout_seconds=45)
		wid = f"w-cron-{self.tag}"
		self._created_worker_ids.append(wid)
		t0 = now_datetime()
		emit_worker_heartbeat(
			worker_id=wid,
			worker_type="STAGE2_FALLBACK",
			queue_name="scheduled_stage2_fallback",
			role="CLOUD",
			state="IDLE",
			last_heartbeat_at=t0 - timedelta(seconds=55),
			persist_db=True,
		)
		health = inspect_worker_health("CLOUD", now_dt=t0)
		w = next(x for x in health["workers"] if x["worker_id"] == wid)
		self.assertEqual(w["online_status"], "ONLINE")
		self.assertEqual(w["health_status"], "HEALTHY")

	def test_cloud_dashboard_per_branch_includes_cloud_branch_master(self):
		self._set_cfg(is_cloud=1, sync_v2_enabled=1)
		bid = f"BR_CBM_{self.tag}"
		doc = frappe.get_doc(
			{
				"doctype": "Cloud Branch Master",
				"branch_id": bid,
				"api_key": f"key-{self.tag}",
				"api_secret": f"sec-{self.tag}",
				"is_active": 1,
			}
		).insert(ignore_permissions=True)
		frappe.db.commit()
		self._created_branches.append(doc.branch_id)

		dash = get_cloud_dashboard_data({"time_range": "24h"})
		found = next((b for b in dash["per_branch"] if b["branch_id"] == bid), None)
		self.assertIsNotNone(found)
		self.assertEqual(found["is_active"], 1)

	def test_branch_scheduler_flag_absent_supervisor_and_distinct_cron_ids(self):
		self._set_cfg(is_cloud=0, sync_v2_enabled=1)

		# 1. Verify scheduler_enabled matches Frappe is_scheduler_inactive() accurately
		with patch("frappe.utils.scheduler.is_scheduler_inactive", return_value=False):
			dash_on = get_branch_dashboard_data({"time_range": "1h"})
			self.assertTrue(dash_on["infrastructure"]["scheduler_enabled"])
		with patch("frappe.utils.scheduler.is_scheduler_inactive", return_value=True):
			dash_off = get_branch_dashboard_data({"time_range": "1h"})
			self.assertFalse(dash_off["infrastructure"]["scheduler_enabled"])

		# 2. Verify check_supervisor_drift reports in_sync=True when supervisor.conf does not exist
		with tempfile.TemporaryDirectory() as tmp:
			missing_sup = os.path.join(tmp, "nonexistent_supervisor.conf")
			drift = check_supervisor_drift(supervisor_conf_path=missing_sup, force_role="BRANCH")
			self.assertFalse(drift["supervisor_conf_present"])
			self.assertFalse(drift["supervisor_sync_required"])
			self.assertTrue(drift["in_sync"])

		# 3. Verify OUTBOX_SENDER and STATUS_POLLER stay distinct even when executed inside same shared RQ worker
		class _SharedWorker:
			name = f"shared-short-{self.tag}"
			pid = os.getppid()

		with patch("rq.get_current_job", return_value=object()), patch(
			"frappe.utils.background_jobs.get_workers", return_value=[_SharedWorker()]
		):
			out_id = hb_mod.resolve_rq_worker_heartbeat_id("OUTBOX_SENDER", "scheduled_outbox")
			poll_id = hb_mod.resolve_rq_worker_heartbeat_id("STATUS_POLLER", "scheduled_status_poll")
			s2_id = hb_mod.resolve_rq_worker_heartbeat_id("STAGE2_RQ", "jk_sync_stage2")
		self.assertNotEqual(out_id, poll_id)
		self.assertTrue(out_id.endswith(":scheduled_outbox:OUTBOX_SENDER"))
		self.assertTrue(poll_id.endswith(":scheduled_status_poll:STATUS_POLLER"))
		self.assertEqual(s2_id, f"rq:shared-short-{self.tag}")

