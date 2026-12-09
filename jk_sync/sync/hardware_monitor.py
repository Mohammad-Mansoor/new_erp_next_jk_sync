"""Isolated Server Hardware & Peak/Off-Peak Resource Monitoring for JK Sync."""

from __future__ import annotations

import json
import math
import os
import shutil
import socket
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import frappe
from frappe.utils import cint, now_datetime

try:
	import psutil
except Exception:  # pragma: no cover
	psutil = None  # type: ignore[assignment]

from jk_sync.sync.dashboard_api import _clean_page_params, _parse_filters, _parse_time_range
from jk_sync.sync.monitoring import _iso_dt

SERVER_METRICS_TABLE = "`jk_sync_server_metrics`"
REDIS_PREV_KEY_PREFIX = "jk_sync:hw:prev:"


def _table_exists(table_name: str) -> bool:
	try:
		return bool(
			frappe.db.sql(
				"SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
				(table_name,),
			)
		)
	except Exception:
		return False


def _node_name() -> str:
	try:
		return socket.gethostname() or "localhost"
	except Exception:
		return "localhost"


def _resolve_node_role() -> tuple[str, str]:
	try:
		cfg = frappe.db.get_singles_dict("Branch Sync Config") or {}
		is_cloud = cint(cfg.get("is_cloud", 0)) == 1
		branch_id = str(cfg.get("branch_id") or ("CLOUD" if is_cloud else "")).strip()
		return ("CLOUD" if is_cloud else "BRANCH"), branch_id
	except Exception:
		return "BRANCH", ""


def _get_redis():
	try:
		from frappe.utils.background_jobs import get_redis_conn

		return get_redis_conn()
	except Exception:
		return None


def _read_prev_counters(slot: str) -> dict[str, Any] | None:
	r = _get_redis()
	if r is None:
		return None
	try:
		raw = r.get(f"{REDIS_PREV_KEY_PREFIX}{slot}")
		if not raw:
			return None
		if isinstance(raw, bytes):
			raw = raw.decode("utf-8", errors="replace")
		return json.loads(raw)
	except Exception:
		return None


def _write_prev_counters(slot: str, data: dict[str, Any]) -> None:
	r = _get_redis()
	if r is None:
		return
	try:
		r.setex(f"{REDIS_PREV_KEY_PREFIX}{slot}", 600, json.dumps(data))
	except Exception:
		pass


def _compute_cpu_delta_pct(prev_times: dict[str, float] | None, cur_times: Any) -> tuple[float, float, float, float]:
	"""Compute (cpu_pct, iowait_pct, user_pct, system_pct) from cumulative cpu_times."""
	cur = {
		"user": float(getattr(cur_times, "user", 0.0) or 0.0),
		"nice": float(getattr(cur_times, "nice", 0.0) or 0.0),
		"system": float(getattr(cur_times, "system", 0.0) or 0.0),
		"idle": float(getattr(cur_times, "idle", 0.0) or 0.0),
		"iowait": float(getattr(cur_times, "iowait", 0.0) or 0.0),
		"irq": float(getattr(cur_times, "irq", 0.0) or 0.0),
		"softirq": float(getattr(cur_times, "softirq", 0.0) or 0.0),
		"steal": float(getattr(cur_times, "steal", 0.0) or 0.0),
	}
	if not prev_times:
		return 0.0, 0.0, 0.0, 0.0

	du = max(0.0, (cur["user"] + cur["nice"]) - (prev_times.get("user", 0.0) + prev_times.get("nice", 0.0)))
	ds = max(0.0, (cur["system"] + cur["irq"] + cur["softirq"]) - (prev_times.get("system", 0.0) + prev_times.get("irq", 0.0) + prev_times.get("softirq", 0.0)))
	di = max(0.0, cur["idle"] - prev_times.get("idle", 0.0))
	dw = max(0.0, cur["iowait"] - prev_times.get("iowait", 0.0))
	dt = max(0.0, cur["steal"] - prev_times.get("steal", 0.0))
	total = du + ds + di + dw + dt
	if total <= 0.0:
		return 0.0, 0.0, 0.0, 0.0

	busy = du + ds + dt
	cpu_pct = round(min(100.0, (busy / total) * 100.0), 2)
	iowait_pct = round(min(100.0, (dw / total) * 100.0), 2)
	user_pct = round(min(100.0, (du / total) * 100.0), 2)
	system_pct = round(min(100.0, (ds / total) * 100.0), 2)
	return cpu_pct, iowait_pct, user_pct, system_pct


def _read_mariadb_metrics() -> dict[str, Any]:
	res: dict[str, Any] = {
		"connections": 0,
		"threads_running": 0,
		"max_used_connections": 0,
		"slow_queries": 0,
		"uptime_seconds": 0,
		"buffer_pool_hit_pct": 100.0,
		"db_size_mb": 0.0,
	}
	try:
		rows = frappe.db.sql(
			"""
			SHOW GLOBAL STATUS WHERE Variable_name IN (
				'Threads_connected', 'Threads_running', 'Max_used_connections',
				'Slow_queries', 'Uptime',
				'Innodb_buffer_pool_reads', 'Innodb_buffer_pool_read_requests'
			)
			"""
		)
		kv = {str(k): int(v) for k, v in rows if str(v).isdigit()}
		res["connections"] = kv.get("Threads_connected", 0)
		res["threads_running"] = kv.get("Threads_running", 0)
		res["max_used_connections"] = kv.get("Max_used_connections", 0)
		res["slow_queries"] = kv.get("Slow_queries", 0)
		res["uptime_seconds"] = kv.get("Uptime", 0)
		reqs = kv.get("Innodb_buffer_pool_read_requests", 0)
		reads = kv.get("Innodb_buffer_pool_reads", 0)
		if reqs > 0:
			res["buffer_pool_hit_pct"] = round(max(0.0, min(100.0, (1.0 - (reads / reqs)) * 100.0)), 2)
	except Exception:
		pass

	try:
		row = frappe.db.sql(
			"""
			SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) / (1024 * 1024)
			FROM information_schema.TABLES
			WHERE TABLE_SCHEMA = DATABASE()
			"""
		)
		res["db_size_mb"] = round(float(row[0][0] or 0.0), 2)
	except Exception:
		pass
	return res


def _read_redis_metrics() -> dict[str, Any]:
	res = {"used_mb": 0.0, "peak_mb": 0.0, "clients": 0, "ok": False}
	r = _get_redis()
	if r is None:
		return res
	try:
		info = r.info("memory")
		clients_info = r.info("clients")
		res["used_mb"] = round(float(info.get("used_memory") or 0) / (1024 * 1024), 2)
		res["peak_mb"] = round(float(info.get("used_memory_peak") or 0) / (1024 * 1024), 2)
		res["clients"] = int(clients_info.get("connected_clients") or 0)
		res["ok"] = True
	except Exception:
		pass
	return res


def _count_sync_events_last_minute(role: str, ref_now: datetime) -> int:
	since = ref_now - timedelta(seconds=60)
	try:
		if role == "CLOUD":
			return int(
				frappe.db.sql(
					"SELECT COUNT(*) FROM `tabBranch Sync Inbox` WHERE `modified` >= %s",
					(since,),
				)[0][0]
			)
		return int(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `tabBranch Sync Outbox` WHERE `modified` >= %s",
				(since,),
			)[0][0]
		)
	except Exception:
		return 0


def _read_top_db_tables(limit: int = 10) -> list[dict[str, Any]]:
	try:
		rows = frappe.db.sql(
			"""
			SELECT
				TABLE_NAME AS table_name,
				TABLE_ROWS AS approx_rows,
				ROUND(DATA_LENGTH / (1024 * 1024), 2) AS data_mb,
				ROUND(INDEX_LENGTH / (1024 * 1024), 2) AS index_mb,
				ROUND((DATA_LENGTH + INDEX_LENGTH) / (1024 * 1024), 2) AS total_mb
			FROM information_schema.TABLES
			WHERE TABLE_SCHEMA = DATABASE()
			ORDER BY (DATA_LENGTH + INDEX_LENGTH) DESC
			LIMIT %s
			""",
			(int(limit),),
			as_dict=True,
		)
		return [
			{
				"table_name": r["table_name"],
				"approx_rows": int(r.get("approx_rows") or 0),
				"data_mb": float(r.get("data_mb") or 0.0),
				"index_mb": float(r.get("index_mb") or 0.0),
				"total_mb": float(r.get("total_mb") or 0.0),
			}
			for r in rows
		]
	except Exception:
		return []


def _dir_size_mb(path: Path, max_files: int = 5000) -> dict[str, Any]:
	if not path.exists():
		return {"path": str(path), "size_mb": 0.0, "files": 0, "truncated": False}
	total_bytes = 0
	files = 0
	truncated = False
	stack = [path]
	try:
		while stack:
			cur = stack.pop()
			with os.scandir(cur) as it:
				for entry in it:
					if entry.is_symlink():
						continue
					if entry.is_dir(follow_symlinks=False):
						stack.append(Path(entry.path))
					elif entry.is_file(follow_symlinks=False):
						total_bytes += entry.stat(follow_symlinks=False).st_size
						files += 1
						if files >= max_files:
							truncated = True
							stack.clear()
							break
	except Exception:
		pass
	return {
		"path": str(path),
		"size_mb": round(total_bytes / (1024 * 1024), 2),
		"files": files,
		"truncated": truncated,
	}


def _read_service_resource_breakdown(total_ram_mb: int) -> list[dict[str, Any]]:
	if psutil is None:
		return []
	groups: dict[str, dict[str, Any]] = {
		"MariaDB (mysqld)": {"service": "MariaDB (mysqld)", "category": "Database", "procs": 0, "rss_mb": 0.0},
		"Redis Server": {"service": "Redis Server", "category": "Cache / Queue", "procs": 0, "rss_mb": 0.0},
		"Gunicorn Web": {"service": "Gunicorn Web", "category": "Web Ingress & UI", "procs": 0, "rss_mb": 0.0},
		"Stage 2 Workers": {"service": "Stage 2 Workers", "category": "Cloud Sync", "procs": 0, "rss_mb": 0.0},
		"Stage 3 Workers": {"service": "Stage 3 Workers", "category": "Cloud Consolidation", "procs": 0, "rss_mb": 0.0},
		"Standard RQ Workers": {"service": "Standard RQ Workers", "category": "Short / Long Queues", "procs": 0, "rss_mb": 0.0},
		"Frappe Scheduler": {"service": "Frappe Scheduler", "category": "Cron Engine", "procs": 0, "rss_mb": 0.0},
		"Node SocketIO": {"service": "Node SocketIO", "category": "Realtime", "procs": 0, "rss_mb": 0.0},
	}
	try:
		for proc in psutil.process_iter(["name", "cmdline", "memory_info"]):
			try:
				name = (proc.info.get("name") or "").lower()
				cmd_list = proc.info.get("cmdline") or []
				cmd = " ".join(str(x) for x in cmd_list).lower()
				mem = proc.info.get("memory_info")
				rss_mb = (float(mem.rss) / (1024 * 1024)) if mem else 0.0

				bucket = None
				if "mysqld" in name or "mariadbd" in name:
					bucket = "MariaDB (mysqld)"
				elif "redis-server" in name:
					bucket = "Redis Server"
				elif "gunicorn" in cmd or "frappe.app:application" in cmd:
					bucket = "Gunicorn Web"
				elif "jk_sync_stage2" in cmd:
					bucket = "Stage 2 Workers"
				elif "jk_sync_stage3" in cmd:
					bucket = "Stage 3 Workers"
				elif "bench" in cmd and "schedule" in cmd:
					bucket = "Frappe Scheduler"
				elif "bench" in cmd and "worker" in cmd:
					bucket = "Standard RQ Workers"
				elif "socketio.js" in cmd:
					bucket = "Node SocketIO"

				if bucket:
					groups[bucket]["procs"] += 1
					groups[bucket]["rss_mb"] += rss_mb
			except (psutil.NoSuchProcess, psutil.AccessDenied):
				continue
	except Exception:
		pass

	out: list[dict[str, Any]] = []
	denom = max(1, total_ram_mb)
	for g in groups.values():
		rss = round(g["rss_mb"], 1)
		out.append(
			{
				"service": g["service"],
				"category": g["category"],
				"procs": g["procs"],
				"rss_mb": rss,
				"ram_pct": round((rss / denom) * 100.0, 2),
			}
		)
	out.sort(key=lambda x: x["rss_mb"], reverse=True)
	return out


def _sample_system_metrics(
	*,
	slot: str,
	interactive: bool = False,
	ref_now: datetime | None = None,
) -> dict[str, Any]:
	now_dt_val = ref_now or now_datetime()
	role, branch_id = _resolve_node_role()
	node = _node_name()
	now_epoch = time.time()

	prev = _read_prev_counters(slot)
	cpu_pct = 0.0
	iowait_pct = 0.0
	user_pct = 0.0
	system_pct = 0.0
	per_core: list[float] = []
	logical_cpus = os.cpu_count() or 1
	physical_cpus = logical_cpus
	boot_uptime_s = 0

	ram_total_mb = 0
	ram_used_mb = 0
	ram_avail_mb = 0
	ram_cached_mb = 0
	ram_pct = 0.0
	swap_total_mb = 0
	swap_used_mb = 0
	swap_pct = 0.0

	disk_total_gb = 0.0
	disk_used_gb = 0.0
	disk_free_gb = 0.0
	disk_pct = 0.0
	disk_read_kbps = 0.0
	disk_write_kbps = 0.0
	net_rx_kbps = 0.0
	net_tx_kbps = 0.0

	try:
		load_1m, load_5m, load_15m = [round(float(x), 2) for x in os.getloadavg()]
	except Exception:
		load_1m, load_5m, load_15m = 0.0, 0.0, 0.0

	if psutil is not None:
		try:
			logical_cpus = psutil.cpu_count(logical=True) or logical_cpus
			physical_cpus = psutil.cpu_count(logical=False) or logical_cpus
			boot_uptime_s = max(0, int(now_epoch - float(psutil.boot_time())))
		except Exception:
			pass

		try:
			cur_cpu = psutil.cpu_times()
			if interactive and not prev:
				psutil.cpu_percent(interval=None)
				per_core = [round(float(x), 1) for x in psutil.cpu_percent(interval=0.12, percpu=True)]
				cpu_pct = round(sum(per_core) / max(1, len(per_core)), 2)
				cur_cpu = psutil.cpu_times()
			else:
				cpu_pct, iowait_pct, user_pct, system_pct = _compute_cpu_delta_pct(
					(prev or {}).get("cpu"), cur_cpu
				)
				if interactive:
					per_core = [round(float(x), 1) for x in psutil.cpu_percent(interval=0.1, percpu=True)]
		except Exception:
			cur_cpu = None

		try:
			vm = psutil.virtual_memory()
			ram_total_mb = int(vm.total / (1024 * 1024))
			ram_used_mb = int(vm.used / (1024 * 1024))
			ram_avail_mb = int(vm.available / (1024 * 1024))
			ram_cached_mb = int(getattr(vm, "cached", 0) / (1024 * 1024))
			ram_pct = round(float(vm.percent), 2)
		except Exception:
			pass

		try:
			sm = psutil.swap_memory()
			swap_total_mb = int(sm.total / (1024 * 1024))
			swap_used_mb = int(sm.used / (1024 * 1024))
			swap_pct = round(float(sm.percent), 2)
		except Exception:
			pass

		try:
			bench_path = frappe.utils.get_bench_path()
		except Exception:
			bench_path = os.getcwd()
		try:
			du = shutil.disk_usage(bench_path)
			disk_total_gb = round(du.total / (1024 ** 3), 2)
			disk_used_gb = round(du.used / (1024 ** 3), 2)
			disk_free_gb = round(du.free / (1024 ** 3), 2)
			disk_pct = round((du.used / max(1, du.total)) * 100.0, 2)
		except Exception:
			pass

		cur_dio = None
		cur_net = None
		try:
			dio = psutil.disk_io_counters()
			if dio is not None:
				cur_dio = {"read": int(dio.read_bytes), "write": int(dio.write_bytes)}
		except Exception:
			pass
		try:
			nio = psutil.net_io_counters()
			if nio is not None:
				cur_net = {"rx": int(nio.bytes_recv), "tx": int(nio.bytes_sent)}
		except Exception:
			pass

		dt_sec = max(0.5, now_epoch - float((prev or {}).get("ts") or now_epoch)) if prev else 0.0
		if prev and dt_sec >= 0.5:
			prev_dio = prev.get("disk") or {}
			if cur_dio and prev_dio:
				disk_read_kbps = round(max(0, cur_dio["read"] - prev_dio.get("read", cur_dio["read"])) / 1024.0 / dt_sec, 2)
				disk_write_kbps = round(max(0, cur_dio["write"] - prev_dio.get("write", cur_dio["write"])) / 1024.0 / dt_sec, 2)
			prev_net = prev.get("net") or {}
			if cur_net and prev_net:
				net_rx_kbps = round(max(0, cur_net["rx"] - prev_net.get("rx", cur_net["rx"])) / 1024.0 / dt_sec, 2)
				net_tx_kbps = round(max(0, cur_net["tx"] - prev_net.get("tx", cur_net["tx"])) / 1024.0 / dt_sec, 2)

		if cur_cpu is not None:
			_write_prev_counters(
				slot,
				{
					"ts": now_epoch,
					"cpu": {
						"user": float(getattr(cur_cpu, "user", 0.0)),
						"nice": float(getattr(cur_cpu, "nice", 0.0)),
						"system": float(getattr(cur_cpu, "system", 0.0)),
						"idle": float(getattr(cur_cpu, "idle", 0.0)),
						"iowait": float(getattr(cur_cpu, "iowait", 0.0)),
						"irq": float(getattr(cur_cpu, "irq", 0.0)),
						"softirq": float(getattr(cur_cpu, "softirq", 0.0)),
						"steal": float(getattr(cur_cpu, "steal", 0.0)),
					},
					"disk": cur_dio,
					"net": cur_net,
				},
			)

	db_stats = _read_mariadb_metrics()
	redis_stats = _read_redis_metrics()
	sync_epm = _count_sync_events_last_minute(role, now_dt_val)

	return {
		"sampled_at": now_dt_val,
		"role": role,
		"branch_id": branch_id,
		"node_name": node,
		"logical_cpus": logical_cpus,
		"physical_cpus": physical_cpus,
		"boot_uptime_seconds": boot_uptime_s,
		"cpu_pct": cpu_pct,
		"iowait_pct": iowait_pct,
		"user_pct": user_pct,
		"system_pct": system_pct,
		"per_core": per_core,
		"load_1m": load_1m,
		"load_5m": load_5m,
		"load_15m": load_15m,
		"ram_total_mb": ram_total_mb,
		"ram_used_mb": ram_used_mb,
		"ram_avail_mb": ram_avail_mb,
		"ram_cached_mb": ram_cached_mb,
		"ram_pct": ram_pct,
		"swap_total_mb": swap_total_mb,
		"swap_used_mb": swap_used_mb,
		"swap_pct": swap_pct,
		"disk_total_gb": disk_total_gb,
		"disk_used_gb": disk_used_gb,
		"disk_free_gb": disk_free_gb,
		"disk_pct": disk_pct,
		"disk_read_kbps": disk_read_kbps,
		"disk_write_kbps": disk_write_kbps,
		"net_rx_kbps": net_rx_kbps,
		"net_tx_kbps": net_tx_kbps,
		"db": db_stats,
		"redis": redis_stats,
		"sync_events_per_min": sync_epm,
	}


def _persist_hardware_sample(sample: dict[str, Any]) -> None:
	if not _table_exists("jk_sync_server_metrics"):
		return
	frappe.db.sql(
		f"""
		INSERT INTO {SERVER_METRICS_TABLE} (
			`sampled_at`, `role`, `node_name`,
			`cpu_pct`, `iowait_pct`, `load_1m`, `load_5m`, `load_15m`,
			`ram_total_mb`, `ram_used_mb`, `ram_pct`, `swap_pct`,
			`disk_total_gb`, `disk_used_gb`, `disk_pct`,
			`disk_read_kbps`, `disk_write_kbps`, `net_rx_kbps`, `net_tx_kbps`,
			`db_connections`, `db_threads_running`, `redis_used_mb`, `sync_events_per_min`
		) VALUES (
			%s, %s, %s,
			%s, %s, %s, %s, %s,
			%s, %s, %s, %s,
			%s, %s, %s,
			%s, %s, %s, %s,
			%s, %s, %s, %s
		)
		""",
		(
			sample["sampled_at"],
			str(sample["role"])[:16],
			str(sample["node_name"])[:140],
			sample["cpu_pct"],
			sample["iowait_pct"],
			sample["load_1m"],
			sample["load_5m"],
			sample["load_15m"],
			sample["ram_total_mb"],
			sample["ram_used_mb"],
			sample["ram_pct"],
			sample["swap_pct"],
			sample["disk_total_gb"],
			sample["disk_used_gb"],
			sample["disk_pct"],
			sample["disk_read_kbps"],
			sample["disk_write_kbps"],
			sample["net_rx_kbps"],
			sample["net_tx_kbps"],
			sample["db"]["connections"],
			sample["db"]["threads_running"],
			sample["redis"]["used_mb"],
			sample["sync_events_per_min"],
		),
	)
	frappe.db.commit()


def collect_hardware_snapshot(*, now_dt: datetime | None = None, persist: bool = True) -> dict[str, Any]:
	"""60s cron entry point sampling CPU, RAM, SSD, Disk/Net IO, MariaDB, Redis, and Sync rate."""
	sample = _sample_system_metrics(slot="cron", interactive=False, ref_now=now_dt)
	if persist:
		try:
			_persist_hardware_sample(sample)
		except Exception:
			pass
	return {
		"role": sample["role"],
		"node_name": sample["node_name"],
		"cpu_pct": sample["cpu_pct"],
		"ram_pct": sample["ram_pct"],
		"disk_pct": sample["disk_pct"],
		"load_1m": sample["load_1m"],
		"db_connections": sample["db"]["connections"],
	}


@frappe.whitelist()
def capture_hardware_sample_now() -> dict[str, Any]:
	"""Manually record a live hardware sample into `jk_sync_server_metrics` for immediate chart feedback."""
	if not (
		frappe.has_permission("Branch Sync Config", "read")
		or frappe.has_permission("System Settings", "read")
	):
		raise frappe.PermissionError("Not permitted to capture hardware monitor metrics.")
	sample = _sample_system_metrics(slot="live", interactive=True)
	_persist_hardware_sample(sample)
	return {"status": "OK", "sampled_at": _iso_dt(sample["sampled_at"]), "cpu_pct": sample["cpu_pct"], "ram_pct": sample["ram_pct"]}


def prune_old_hardware_metrics(*, retention_days: int | None = None, batch_size: int = 1000, now_dt: datetime | None = None) -> dict[str, Any]:
	"""Hourly retention cleanup keeping `jk_sync_server_metrics` bounded."""
	if not _table_exists("jk_sync_server_metrics"):
		return {"deleted": 0}
	if retention_days is None:
		cfg = frappe.db.get_singles_dict("Branch Sync Config") or {}
		raw = cint(cfg.get("metrics_retention_days") or 90)
		days = max(1, raw if raw > 0 else 90)
	else:
		days = max(1, int(retention_days))
	ref_now = now_dt or now_datetime()
	cutoff = ref_now - timedelta(days=days)
	total_deleted = 0
	clamped_batch = max(1, min(5000, int(batch_size)))
	for _ in range(20):
		frappe.db.sql(
			f"DELETE FROM {SERVER_METRICS_TABLE} WHERE `sampled_at` < %s ORDER BY `id` ASC LIMIT {clamped_batch}",
			(cutoff,),
		)
		cur = getattr(frappe.db, "_cursor", None)
		deleted = int(cur.rowcount) if cur is not None and cur.rowcount is not None else 0
		frappe.db.commit()
		total_deleted += deleted
		if deleted < clamped_batch:
			break
	return {"retention_days": days, "deleted": total_deleted}


def _compute_hardware_health(sample: dict[str, Any]) -> dict[str, Any]:
	reasons: list[str] = []
	level = "HEALTHY"

	def _escalate(target: str, msg: str) -> None:
		nonlocal level
		reasons.append(msg)
		if target == "CRITICAL":
			level = "CRITICAL"
		elif target == "DEGRADED" and level == "HEALTHY":
			level = "DEGRADED"

	cpus = max(1, int(sample.get("logical_cpus") or 1))
	if sample["disk_pct"] >= 90:
		_escalate("CRITICAL", f"SSD storage critically full ({sample['disk_pct']}% used).")
	elif sample["disk_pct"] >= 80:
		_escalate("DEGRADED", f"SSD storage passing 80% ({sample['disk_pct']}% used).")

	if sample["ram_pct"] >= 92:
		_escalate("CRITICAL", f"RAM critically high ({sample['ram_pct']}% used).")
	elif sample["ram_pct"] >= 85:
		_escalate("DEGRADED", f"RAM usage elevated ({sample['ram_pct']}% used).")

	if sample["swap_pct"] >= 50:
		_escalate("CRITICAL", f"Heavy swap usage ({sample['swap_pct']}%) — memory pressure.")
	elif sample["swap_pct"] >= 25:
		_escalate("DEGRADED", f"Swap usage elevated ({sample['swap_pct']}%).")

	if sample["cpu_pct"] >= 92:
		_escalate("CRITICAL", f"CPU saturated ({sample['cpu_pct']}%).")
	elif sample["cpu_pct"] >= 82:
		_escalate("DEGRADED", f"CPU utilization elevated ({sample['cpu_pct']}%).")

	if sample["load_1m"] >= cpus * 2.0:
		_escalate("CRITICAL", f"1m Load Average ({sample['load_1m']}) > 2x cores ({cpus}).")
	elif sample["load_1m"] >= cpus * 1.2:
		_escalate("DEGRADED", f"1m Load Average ({sample['load_1m']}) > 1.2x cores ({cpus}).")

	if sample["iowait_pct"] >= 25:
		_escalate("DEGRADED", f"High Disk I/O wait ({sample['iowait_pct']}%).")

	if not reasons:
		reasons = [
			f"Server resources healthy ({sample['cpu_pct']}% CPU, {sample['ram_pct']}% RAM, {sample['disk_pct']}% SSD)."
		]

	return {"status": level, "reasons": reasons}


def _stat_block(rows: list[dict[str, Any]], key: str) -> dict[str, Any]:
	if not rows:
		return {"min": 0.0, "avg": 0.0, "p95": 0.0, "max": 0.0, "peak_at": None}
	vals = sorted(float(r.get(key) or 0.0) for r in rows)
	peak_row = max(rows, key=lambda r: float(r.get(key) or 0.0))
	p95_idx = min(len(vals) - 1, max(0, int(math.ceil(0.95 * len(vals))) - 1))
	return {
		"min": round(vals[0], 2),
		"avg": round(sum(vals) / len(vals), 2),
		"p95": round(vals[p95_idx], 2),
		"max": round(vals[-1], 2),
		"peak_at": _iso_dt(peak_row.get("sampled_at")),
	}


@frappe.whitelist()
def get_hardware_dashboard_data(filters: str | dict[str, Any] | None = None) -> dict[str, Any]:
	"""Return live Server Hardware metrics + historical Peak/Off-Peak analytics & logs."""
	if not (
		frappe.has_permission("Branch Sync Config", "read")
		or frappe.has_permission("System Settings", "read")
	):
		raise frappe.PermissionError("Not permitted to view Server Hardware Monitor.")

	f = _parse_filters(filters)
	ref_now = now_datetime()
	tr_raw = str(f.get("time_range") or "24h").strip().lower()
	if tr_raw == "6h":
		start_dt, end_dt, range_label = ref_now - timedelta(hours=6), ref_now, "6h"
	elif tr_raw == "30d":
		start_dt, end_dt, range_label = ref_now - timedelta(days=30), ref_now, "30d"
	else:
		if f.get("from_date") and not f.get("from_dt"):
			f["from_dt"] = f.get("from_date")
		if f.get("to_date") and not f.get("to_dt"):
			f["to_dt"] = f.get("to_date")
		start_dt, end_dt, _bucket_min, range_label = _parse_time_range(f, ref_now)
	page, page_size = _clean_page_params(f)
	offset = (page - 1) * page_size
	role_filter = (f.get("role") or "").strip().upper()
	node_filter = (f.get("node_name") or "").strip()

	live = _sample_system_metrics(slot="live", interactive=True, ref_now=ref_now)
	health = _compute_hardware_health(live)
	services = _read_service_resource_breakdown(live["ram_total_mb"])
	top_tables = _read_top_db_tables(limit=10)

	folder_sizes: list[dict[str, Any]] = []
	try:
		bench_dir = Path(frappe.utils.get_bench_path())
		site_dir = Path(frappe.get_site_path())
		folder_sizes = [
			{"label": "Bench Logs", **_dir_size_mb(bench_dir / "logs")},
			{"label": "Site Backups", **_dir_size_mb(site_dir / "private" / "backups")},
			{"label": "Site Private Files", **_dir_size_mb(site_dir / "private" / "files")},
			{"label": "Site Public Files", **_dir_size_mb(site_dir / "public" / "files")},
		]
	except Exception:
		pass

	# Historical Series + Peak vs Off-Peak Analytics
	series: list[dict[str, Any]] = []
	hourly_profile: list[dict[str, Any]] = []
	peak_summary: dict[str, Any] = {}
	history_page: dict[str, Any] = {"total": 0, "page": page, "page_size": page_size, "total_pages": 1, "items": []}
	node_options: list[str] = [live["node_name"]]
	peak_hour_info: dict[str, Any] | None = None
	off_peak_hour_info: dict[str, Any] | None = None

	if _table_exists("jk_sync_server_metrics"):
		w_parts = ["`sampled_at` <= %s"]
		w_params: list[Any] = [end_dt]
		if start_dt is not None:
			w_parts.append("`sampled_at` >= %s")
			w_params.append(start_dt)
		if role_filter in {"CLOUD", "BRANCH"}:
			w_parts.append("`role` = %s")
			w_params.append(role_filter)
		if node_filter:
			w_parts.append("`node_name` = %s")
			w_params.append(node_filter)
		where_sql = " AND ".join(w_parts)

		node_rows = frappe.db.sql("SELECT DISTINCT `node_name` FROM `jk_sync_server_metrics` ORDER BY `node_name`")
		if node_rows:
			node_options = sorted({str(r[0]) for r in node_rows if r[0]} | {live["node_name"]})

		# Downsample bucket expression for long time windows so charts stay fast
		span_hours = ((end_dt - start_dt).total_seconds() / 3600.0) if start_dt else 720.0
		if span_hours <= 6:
			bucket_fmt = "%%Y-%%m-%%d %%H:%%i"
		elif span_hours <= 36:
			bucket_expr = "FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(`sampled_at`) / 300) * 300)"
			bucket_fmt = None
		elif span_hours <= 168:
			bucket_expr = "FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(`sampled_at`) / 900) * 900)"
			bucket_fmt = None
		else:
			bucket_fmt = "%%Y-%%m-%%d %%H:00"

		grp_expr = f"DATE_FORMAT(`sampled_at`, '{bucket_fmt}')" if bucket_fmt else bucket_expr
		series_rows = frappe.db.sql(
			f"""
			SELECT
				{grp_expr} AS `bucket`,
				ROUND(AVG(`cpu_pct`), 2) AS `avg_cpu`,
				ROUND(MAX(`cpu_pct`), 2) AS `max_cpu`,
				ROUND(AVG(`iowait_pct`), 2) AS `avg_iowait`,
				ROUND(AVG(`ram_pct`), 2) AS `avg_ram`,
				ROUND(MAX(`ram_pct`), 2) AS `max_ram`,
				ROUND(AVG(`load_1m`), 2) AS `avg_load`,
				ROUND(AVG(`disk_pct`), 2) AS `avg_disk_pct`,
				ROUND(AVG(`disk_read_kbps` + `disk_write_kbps`), 2) AS `avg_disk_kbps`,
				ROUND(AVG(`net_rx_kbps` + `net_tx_kbps`), 2) AS `avg_net_kbps`,
				ROUND(AVG(`db_connections`), 1) AS `avg_db_conns`,
				ROUND(AVG(`sync_events_per_min`), 1) AS `avg_sync_epm`,
				ROUND(MAX(`sync_events_per_min`), 0) AS `max_sync_epm`
			FROM {SERVER_METRICS_TABLE}
			WHERE {where_sql}
			GROUP BY `bucket`
			ORDER BY `bucket` ASC
			LIMIT 360
			""",
			tuple(w_params),
			as_dict=True,
		)
		series = [
			{
				"label": str(r["bucket"]),
				"avg_cpu": float(r["avg_cpu"] or 0),
				"max_cpu": float(r["max_cpu"] or 0),
				"avg_iowait": float(r["avg_iowait"] or 0),
				"avg_ram": float(r["avg_ram"] or 0),
				"max_ram": float(r["max_ram"] or 0),
				"avg_load": float(r["avg_load"] or 0),
				"avg_disk_pct": float(r["avg_disk_pct"] or 0),
				"avg_disk_kbps": float(r["avg_disk_kbps"] or 0),
				"avg_net_kbps": float(r["avg_net_kbps"] or 0),
				"avg_db_conns": float(r["avg_db_conns"] or 0),
				"avg_sync_epm": float(r["avg_sync_epm"] or 0),
				"max_sync_epm": int(r["max_sync_epm"] or 0),
			}
			for r in series_rows
		]

		# Bounded raw rows in window for exact peak/off-peak percentiles
		raw_stats_rows = frappe.db.sql(
			f"""
			SELECT `sampled_at`, `cpu_pct`, `iowait_pct`, `load_1m`, `ram_pct`, `disk_pct`,
			       (`disk_read_kbps` + `disk_write_kbps`) AS `disk_io_kbps`,
			       `db_connections`, `sync_events_per_min`
			FROM {SERVER_METRICS_TABLE}
			WHERE {where_sql}
			ORDER BY `sampled_at` DESC
			LIMIT 15000
			""",
			tuple(w_params),
			as_dict=True,
		)
		peak_summary = {
			"sample_count": len(raw_stats_rows),
			"cpu": _stat_block(raw_stats_rows, "cpu_pct"),
			"ram": _stat_block(raw_stats_rows, "ram_pct"),
			"load_1m": _stat_block(raw_stats_rows, "load_1m"),
			"disk_pct": _stat_block(raw_stats_rows, "disk_pct"),
			"disk_io_kbps": _stat_block(raw_stats_rows, "disk_io_kbps"),
			"db_connections": _stat_block(raw_stats_rows, "db_connections"),
			"sync_events_per_min": _stat_block(raw_stats_rows, "sync_events_per_min"),
		}

		# 24-Hour Clock Profile (Peak vs Off-Peak hours)
		hr_rows = frappe.db.sql(
			f"""
			SELECT
				HOUR(`sampled_at`) AS `hr`,
				COUNT(*) AS `samples`,
				ROUND(AVG(`cpu_pct`), 2) AS `avg_cpu`,
				ROUND(MAX(`cpu_pct`), 2) AS `max_cpu`,
				ROUND(AVG(`ram_pct`), 2) AS `avg_ram`,
				ROUND(MAX(`ram_pct`), 2) AS `max_ram`,
				ROUND(AVG(`load_1m`), 2) AS `avg_load`,
				ROUND(AVG(`sync_events_per_min`), 1) AS `avg_sync_epm`
			FROM {SERVER_METRICS_TABLE}
			WHERE {where_sql}
			GROUP BY HOUR(`sampled_at`)
			ORDER BY `hr` ASC
			""",
			tuple(w_params),
			as_dict=True,
		)
		hr_map = {int(r["hr"]): r for r in hr_rows}
		valid_avgs = [float(r["avg_cpu"] or 0) for r in hr_rows]
		mean_cpu = (sum(valid_avgs) / len(valid_avgs)) if valid_avgs else 0.0

		for h in range(24):
			r = hr_map.get(h)
			if not r:
				hourly_profile.append(
					{
						"hour": h,
						"label": f"{h:02d}:00",
						"samples": 0,
						"avg_cpu": 0.0,
						"max_cpu": 0.0,
						"avg_ram": 0.0,
						"max_ram": 0.0,
						"avg_load": 0.0,
						"avg_sync_epm": 0.0,
						"band": "NO_DATA",
					}
				)
				continue
			ac = float(r["avg_cpu"] or 0)
			if ac >= max(65.0, mean_cpu * 1.4):
				band = "PEAK"
			elif ac >= max(40.0, mean_cpu * 1.1):
				band = "ELEVATED"
			elif ac <= max(15.0, mean_cpu * 0.7):
				band = "OFF_PEAK"
			else:
				band = "NORMAL"
			hourly_profile.append(
				{
					"hour": h,
					"label": f"{h:02d}:00",
					"samples": int(r["samples"] or 0),
					"avg_cpu": ac,
					"max_cpu": float(r["max_cpu"] or 0),
					"avg_ram": float(r["avg_ram"] or 0),
					"max_ram": float(r["max_ram"] or 0),
					"avg_load": float(r["avg_load"] or 0),
					"avg_sync_epm": float(r["avg_sync_epm"] or 0),
					"band": band,
				}
			)

		populated_hours = [x for x in hourly_profile if x["samples"] > 0]
		if populated_hours:
			peak_hour_info = max(populated_hours, key=lambda x: (x["avg_cpu"], x["max_cpu"]))
			off_peak_hour_info = min(populated_hours, key=lambda x: (x["avg_cpu"], x["avg_ram"]))

		# Paginated Historical Log Table
		total_hist = int(
			frappe.db.sql(f"SELECT COUNT(*) FROM {SERVER_METRICS_TABLE} WHERE {where_sql}", tuple(w_params))[0][0]
		)
		hist_rows = frappe.db.sql(
			f"""
			SELECT `id`, `sampled_at`, `role`, `node_name`, `cpu_pct`, `iowait_pct`, `load_1m`,
			       `ram_total_mb`, `ram_used_mb`, `ram_pct`, `swap_pct`,
			       `disk_total_gb`, `disk_used_gb`, `disk_pct`,
			       `disk_read_kbps`, `disk_write_kbps`, `net_rx_kbps`, `net_tx_kbps`,
			       `db_connections`, `db_threads_running`, `redis_used_mb`, `sync_events_per_min`
			FROM {SERVER_METRICS_TABLE}
			WHERE {where_sql}
			ORDER BY `sampled_at` DESC, `id` DESC
			LIMIT %s OFFSET %s
			""",
			tuple([*w_params, page_size, offset]),
			as_dict=True,
		)
		history_page = {
			"total": total_hist,
			"page": page,
			"page_size": page_size,
			"total_pages": max(1, math.ceil(total_hist / page_size)) if total_hist else 1,
			"items": [
				{
					**{k: (float(v) if hasattr(v, "quantize") else v) for k, v in r.items() if k != "sampled_at"},
					"sampled_at": _iso_dt(r["sampled_at"]),
				}
				for r in hist_rows
			],
		}

	return {
		"checked_at": _iso_dt(live["sampled_at"]),
		"time_range": range_label,
		"overall_health": health,
		"live": {
			"role": live["role"],
			"branch_id": live["branch_id"],
			"node_name": live["node_name"],
			"logical_cpus": live["logical_cpus"],
			"physical_cpus": live["physical_cpus"],
			"boot_uptime_seconds": live["boot_uptime_seconds"],
			"cpu_pct": live["cpu_pct"],
			"iowait_pct": live["iowait_pct"],
			"user_pct": live["user_pct"],
			"system_pct": live["system_pct"],
			"per_core": live["per_core"],
			"load_1m": live["load_1m"],
			"load_5m": live["load_5m"],
			"load_15m": live["load_15m"],
			"ram_total_mb": live["ram_total_mb"],
			"ram_used_mb": live["ram_used_mb"],
			"ram_avail_mb": live["ram_avail_mb"],
			"ram_cached_mb": live["ram_cached_mb"],
			"ram_pct": live["ram_pct"],
			"swap_total_mb": live["swap_total_mb"],
			"swap_used_mb": live["swap_used_mb"],
			"swap_pct": live["swap_pct"],
			"disk_total_gb": live["disk_total_gb"],
			"disk_used_gb": live["disk_used_gb"],
			"disk_free_gb": live["disk_free_gb"],
			"disk_pct": live["disk_pct"],
			"disk_read_kbps": live["disk_read_kbps"],
			"disk_write_kbps": live["disk_write_kbps"],
			"net_rx_kbps": live["net_rx_kbps"],
			"net_tx_kbps": live["net_tx_kbps"],
			"db": live["db"],
			"redis": live["redis"],
			"sync_events_per_min": live["sync_events_per_min"],
		},
		"services": services,
		"storage": {
			"folders": folder_sizes,
			"top_tables": top_tables,
		},
		"peak_summary": peak_summary,
		"peak_hour": peak_hour_info,
		"off_peak_hour": off_peak_hour_info,
		"hourly_profile": hourly_profile,
		"series": series,
		"history": history_page,
		"filter_options": {
			"nodes": node_options,
			"roles": ["ALL", "CLOUD", "BRANCH"],
		},
	}
