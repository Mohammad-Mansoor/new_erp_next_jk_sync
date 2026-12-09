"""Phase 2.13 — Isolated Server Hardware & Peak/Off-Peak Resource Monitor Tests."""

from __future__ import annotations

import json
import uuid
from datetime import timedelta

import frappe
from frappe.tests.utils import FrappeTestCase
from frappe.utils import now_datetime

from jk_sync.sync.hardware_monitor import (
	capture_hardware_sample_now,
	collect_hardware_snapshot,
	get_hardware_dashboard_data,
	prune_old_hardware_metrics,
)


class TestPhase213HardwareMonitor(FrappeTestCase):
	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.db.rollback()
		self.tag = uuid.uuid4().hex[:8].upper()
		self.test_node = f"hw-test-node-{self.tag}"

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		frappe.db.rollback()
		frappe.db.sql("DELETE FROM `jk_sync_server_metrics` WHERE `node_name` = %s", (self.test_node,))
		# Clean up any snapshot created for live hostname during this test window
		frappe.db.sql(
			"DELETE FROM `jk_sync_server_metrics` WHERE `sampled_at` >= NOW() - INTERVAL 10 MINUTE AND `node_name` != %s",
			(self.test_node,),
		)
		frappe.db.commit()

	def test_01_collect_snapshot_and_permissions(self) -> None:
		res = collect_hardware_snapshot(persist=True)
		self.assertIn("cpu_pct", res)
		self.assertIn("ram_pct", res)
		self.assertIn("disk_pct", res)
		self.assertGreaterEqual(float(res["ram_pct"]), 0.0)
		self.assertGreater(float(res["disk_pct"]), 0.0)

		frappe.set_user("Guest")
		with self.assertRaises(frappe.PermissionError):
			get_hardware_dashboard_data()
		with self.assertRaises(frappe.PermissionError):
			capture_hardware_sample_now()
		frappe.set_user("Administrator")

	def test_02_peak_vs_off_peak_hourly_profile_and_aggregation(self) -> None:
		base_day = (now_datetime() - timedelta(hours=12)).replace(minute=15, second=0, microsecond=0)
		off_peak_ts = base_day.replace(hour=3)
		normal_ts = base_day.replace(hour=10)
		peak_ts = base_day.replace(hour=19)

		samples = [
			(off_peak_ts, "CLOUD", self.test_node, 8.5, 0.4, 0.25, 32768, 9000, 27.5, 0.0, 400.0, 120.0, 30.0, 50.0, 100.0, 20.0, 30.0, 12, 1, 40.0, 5),
			(normal_ts, "CLOUD", self.test_node, 42.0, 2.1, 2.40, 32768, 16000, 48.8, 1.0, 400.0, 122.0, 30.5, 400.0, 900.0, 150.0, 220.0, 45, 4, 85.0, 90),
			(peak_ts, "CLOUD", self.test_node, 84.5, 6.5, 6.20, 32768, 25000, 76.3, 4.0, 400.0, 125.0, 31.3, 1800.0, 3200.0, 900.0, 1100.0, 110, 11, 140.0, 260),
		]
		for s in samples:
			frappe.db.sql(
				"""
				INSERT INTO `jk_sync_server_metrics` (
					`sampled_at`, `role`, `node_name`, `cpu_pct`, `iowait_pct`, `load_1m`,
					`ram_total_mb`, `ram_used_mb`, `ram_pct`, `swap_pct`,
					`disk_total_gb`, `disk_used_gb`, `disk_pct`,
					`disk_read_kbps`, `disk_write_kbps`, `net_rx_kbps`, `net_tx_kbps`,
					`db_connections`, `db_threads_running`, `redis_used_mb`, `sync_events_per_min`
				) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
				""",
				s,
			)
		frappe.db.commit()

		data = get_hardware_dashboard_data({"time_range": "all", "node_name": self.test_node, "role": "CLOUD"})
		self.assertEqual(data["peak_summary"]["sample_count"], 3)
		self.assertEqual(data["peak_summary"]["cpu"]["max"], 84.5)
		self.assertEqual(data["peak_summary"]["cpu"]["min"], 8.5)
		self.assertEqual(data["peak_summary"]["ram"]["max"], 76.3)
		self.assertEqual(data["peak_summary"]["db_connections"]["max"], 110)

		self.assertIsNotNone(data["peak_hour"])
		self.assertIsNotNone(data["off_peak_hour"])
		self.assertEqual(data["peak_hour"]["hour"], 19)
		self.assertEqual(data["peak_hour"]["band"], "PEAK")
		self.assertEqual(data["off_peak_hour"]["hour"], 3)
		self.assertEqual(data["off_peak_hour"]["band"], "OFF_PEAK")

		self.assertEqual(len(data["hourly_profile"]), 24)
		self.assertEqual(data["history"]["total"], 3)
		self.assertIn("services", data)
		self.assertIn("storage", data)
		self.assertGreaterEqual(len(data["storage"]["top_tables"]), 1)

		for tr in ("15m", "1h", "6h", "24h", "7d", "30d"):
			tr_res = get_hardware_dashboard_data({"time_range": tr, "node_name": self.test_node})
			self.assertEqual(tr_res["time_range"], tr)

	def test_03_retention_prunes_only_expired_rows(self) -> None:
		old_ts = now_datetime() - timedelta(days=120)
		new_ts = now_datetime() - timedelta(days=1)
		for ts, cpu in ((old_ts, 11.1), (new_ts, 22.2)):
			frappe.db.sql(
				"""
				INSERT INTO `jk_sync_server_metrics` (`sampled_at`, `role`, `node_name`, `cpu_pct`)
				VALUES (%s, 'CLOUD', %s, %s)
				""",
				(ts, self.test_node, cpu),
			)
		frappe.db.commit()

		res = prune_old_hardware_metrics(retention_days=90, batch_size=50)
		self.assertGreaterEqual(res["deleted"], 1)
		rem = frappe.db.sql(
			"SELECT `cpu_pct` FROM `jk_sync_server_metrics` WHERE `node_name` = %s",
			(self.test_node,),
			as_dict=True,
		)
		self.assertEqual(len(rem), 1)
		self.assertEqual(float(rem[0]["cpu_pct"]), 22.2)
