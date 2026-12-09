"""Role-based Bench process configuration reconciliation and Supervisor drift detection.

Responsibilities:
- Reconcile ``sites/common_site_config.json`` and ``Procfile`` idempotently during ``bench migrate``
  or CLI invocation based on node role (Cloud ``is_cloud=1`` vs Branch ``is_cloud=0``).
- Never spawn permanent background processes inside ``after_migrate`` or web requests; Supervisor
  owns the process lifecycle.
- Detect stale or missing ``config/supervisor.conf`` entries accurately and report explicit
  privileged commands required when host-level Supervisor regeneration/reload is needed.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

import frappe
from frappe.utils import cint

from jk_sync.sync.runtime_locks import record_runtime_marker

MARKER_DEPLOY_PROCESS_CONFIG = "deploy:process_config"

STAGE2_QUEUE = "jk_sync_stage2"
STAGE3_QUEUE = "jk_sync_stage3"
STAGE2_TIMEOUT = 180
STAGE3_TIMEOUT = 240

PROCFILE_STAGE2_LINE = (
	"worker_jk_sync_stage2:  bench worker --queue jk_sync_stage2 "
	"1>> logs/worker_jk_sync_stage2.log 2>> logs/worker_jk_sync_stage2.error.log"
)
PROCFILE_STAGE3_LINE = (
	"worker_jk_sync_stage3:  bench worker --queue jk_sync_stage3 "
	"1>> logs/worker_jk_sync_stage3.log 2>> logs/worker_jk_sync_stage3.error.log"
)


def _resolve_bench_path(bench_path: str | Path | None = None) -> Path:
	if bench_path is not None:
		return Path(bench_path)
	try:
		return Path(frappe.utils.get_bench_path())
	except Exception:
		return Path(frappe.local.sites_path).parent


def _read_role_settings(force_role: str | None = None) -> dict[str, Any]:
	cfg: dict[str, Any] = {}
	try:
		cfg = frappe.db.get_singles_dict("Branch Sync Config") or {}
	except Exception:
		cfg = {}

	if force_role is not None:
		is_cloud = str(force_role).upper() == "CLOUD"
	else:
		is_cloud = cint(cfg.get("is_cloud") or 0) == 1

	stage2_cnt = max(1, min(8, cint(cfg.get("stage2_worker_count") or 3)))
	stage3_cnt = max(1, min(8, cint(cfg.get("stage3_worker_count") or 3)))
	default_web = 6 if is_cloud else 4
	web_cnt = max(2, min(16, cint(cfg.get("gunicorn_worker_count") or default_web)))

	return {
		"role": "CLOUD" if is_cloud else "BRANCH",
		"is_cloud": is_cloud,
		"stage2_worker_count": stage2_cnt,
		"stage3_worker_count": stage3_cnt,
		"gunicorn_worker_count": web_cnt,
	}


def _should_preserve_queues_on_shared_dev_bench(bench_dir: Path, is_cloud: bool) -> bool:
	"""Protect multi-site dev benches where tests run Stage 2/3 queues even when current site has is_cloud=0."""
	if is_cloud:
		return False
	try:
		if cint((frappe.get_site_config() or {}).get("developer_mode") or 0) == 1:
			return True
	except Exception:
		pass

	sites_dir = bench_dir / "sites"
	if not sites_dir.is_dir():
		return False
	# If multiple sites exist in sites/, check whether dev/test mode is active in common_site_config
	site_dirs = [
		p
		for p in sites_dir.iterdir()
		if p.is_dir() and (p / "site_config.json").is_file()
	]
	if len(site_dirs) > 1:
		return True
	return False


def _reconcile_common_site_config(
	config_path: Path,
	*,
	is_cloud: bool,
	stage2_workers: int,
	stage3_workers: int,
	gunicorn_workers: int,
	preserve_dev_queues: bool = False,
) -> tuple[bool, dict[str, Any]]:
	"""Idempotently reconcile sites/common_site_config.json for the active node role."""
	existing: dict[str, Any] = {}
	if config_path.is_file():
		try:
			existing = json.loads(config_path.read_text(encoding="utf-8")) or {}
		except Exception:
			existing = {}

	updated = json.loads(json.dumps(existing))
	workers = dict(updated.get("workers") or {})

	if is_cloud:
		workers[STAGE2_QUEUE] = {"timeout": STAGE2_TIMEOUT, "background_workers": int(stage2_workers)}
		workers[STAGE3_QUEUE] = {"timeout": STAGE3_TIMEOUT, "background_workers": int(stage3_workers)}
		updated["workers"] = workers
		updated["gunicorn_workers"] = int(gunicorn_workers)
		if "http_timeout" not in updated or int(updated.get("http_timeout") or 0) < 120:
			updated["http_timeout"] = 120
		if not updated.get("background_workers"):
			updated["background_workers"] = 1
	else:
		if not preserve_dev_queues:
			workers.pop(STAGE2_QUEUE, None)
			workers.pop(STAGE3_QUEUE, None)
			if workers:
				updated["workers"] = workers
			else:
				updated.pop("workers", None)
			updated["gunicorn_workers"] = int(gunicorn_workers)
			if not updated.get("background_workers"):
				updated["background_workers"] = 1

	changed = updated != existing
	if changed:
		config_path.parent.mkdir(parents=True, exist_ok=True)
		tmp_path = config_path.with_suffix(".json.tmp")
		tmp_path.write_text(json.dumps(updated, indent=1) + "\n", encoding="utf-8")
		os.replace(tmp_path, config_path)
	return changed, updated


def _reconcile_procfile(
	procfile_path: Path,
	*,
	is_cloud: bool,
	preserve_dev_queues: bool = False,
) -> bool:
	"""Idempotently align Procfile sync worker declarations with node role."""
	if not procfile_path.is_file():
		return False
	try:
		original = procfile_path.read_text(encoding="utf-8")
	except Exception:
		return False

	lines = original.splitlines()
	cleaned = [
		ln
		for ln in lines
		if not ln.strip().startswith("worker_jk_sync_stage2:")
		and not ln.strip().startswith("worker_jk_sync_stage3:")
	]

	if is_cloud or preserve_dev_queues:
		cleaned.extend([PROCFILE_STAGE2_LINE, PROCFILE_STAGE3_LINE])
		new_text = "\n".join(cleaned).rstrip() + "\n"
	else:
		new_text = "\n".join(cleaned).rstrip() + "\n"

	if new_text == original:
		return False
	try:
		tmp = procfile_path.with_suffix(".tmp")
		tmp.write_text(new_text, encoding="utf-8")
		os.replace(tmp, procfile_path)
		return True
	except Exception:
		return False


def inspect_supervisor_drift(
	supervisor_conf_path: Path,
	*,
	is_cloud: bool,
	stage2_workers: int,
	stage3_workers: int,
) -> dict[str, Any]:
	"""Detect whether config/supervisor.conf matches the target Cloud or Branch worker topology."""
	if not supervisor_conf_path.is_file():
		return {
			"supervisor_conf_present": False,
			"supervisor_sync_required": False,
			"in_sync": True,
			"drift_reasons": [],
			"drifts": [],
			"detected_programs": [],
		}

	text = supervisor_conf_path.read_text(encoding="utf-8", errors="replace")
	has_s2 = f"--queue {STAGE2_QUEUE}" in text
	has_s3 = f"--queue {STAGE3_QUEUE}" in text
	has_sched = "bench schedule" in text or "frappe-schedule" in text

	programs = re.findall(r"^\[program:([^\]]+)\]", text, flags=re.MULTILINE)
	drift: list[str] = []

	if not has_sched:
		drift.append("Missing scheduler program in supervisor.conf")

	def _extract_numprocs(prog_substr: str) -> int | None:
		blocks = text.split("[program:")
		for blk in blocks[1:]:
			hdr = blk.splitlines()[0]
			if prog_substr in hdr:
				m = re.search(r"^\s*numprocs\s*=\s*(\d+)", blk, flags=re.MULTILINE)
				return int(m.group(1)) if m else 1
		return None

	s2_numprocs = _extract_numprocs(f"frappe-{STAGE2_QUEUE}-worker")
	s3_numprocs = _extract_numprocs(f"frappe-{STAGE3_QUEUE}-worker")

	if is_cloud:
		if not has_s2:
			drift.append(f"Missing Supervisor worker for Cloud queue '{STAGE2_QUEUE}'")
		elif s2_numprocs != int(stage2_workers):
			drift.append(
				f"Supervisor '{STAGE2_QUEUE}' numprocs={s2_numprocs} differs from configured {stage2_workers}"
			)
		if not has_s3:
			drift.append(f"Missing Supervisor worker for Cloud queue '{STAGE3_QUEUE}'")
		elif s3_numprocs != int(stage3_workers):
			drift.append(
				f"Supervisor '{STAGE3_QUEUE}' numprocs={s3_numprocs} differs from configured {stage3_workers}"
			)
	else:
		if has_s2:
			drift.append(f"Obsolete Cloud worker '{STAGE2_QUEUE}' still present in Branch supervisor.conf")
		if has_s3:
			drift.append(f"Obsolete Cloud worker '{STAGE3_QUEUE}' still present in Branch supervisor.conf")

	return {
		"supervisor_conf_present": True,
		"supervisor_sync_required": len(drift) > 0,
		"in_sync": len(drift) == 0,
		"drift_reasons": drift,
		"drifts": drift,
		"detected_programs": programs,
		"stage2_numprocs": s2_numprocs,
		"stage3_numprocs": s3_numprocs,
	}


def check_supervisor_drift(
	*,
	bench_path: str | Path | None = None,
	supervisor_conf_path: str | Path | None = None,
	force_role: str | None = None,
) -> dict[str, Any]:
	"""Convenience wrapper inspecting Supervisor drift using live Branch Sync Config role settings."""
	bench_dir = _resolve_bench_path(bench_path)
	sup_file = Path(supervisor_conf_path) if supervisor_conf_path else (bench_dir / "config" / "supervisor.conf")
	role_cfg = _read_role_settings(force_role=force_role)
	return inspect_supervisor_drift(
		sup_file,
		is_cloud=role_cfg["is_cloud"],
		stage2_workers=role_cfg["stage2_worker_count"],
		stage3_workers=role_cfg["stage3_worker_count"],
	)


def reconcile_process_config(
	*,
	bench_path: str | Path | None = None,
	config_path: str | Path | None = None,
	procfile_path: str | Path | None = None,
	supervisor_conf_path: str | Path | None = None,
	force_role: str | None = None,
	persist_marker: bool = True,
	skip_dev_preservation_check: bool = False,
) -> dict[str, Any]:
	"""Idempotently reconcile Bench process configuration for Cloud or Branch role."""
	bench_dir = _resolve_bench_path(bench_path)
	cfg_file = Path(config_path) if config_path else (bench_dir / "sites" / "common_site_config.json")
	proc_file = Path(procfile_path) if procfile_path else (bench_dir / "Procfile")
	sup_file = Path(supervisor_conf_path) if supervisor_conf_path else (bench_dir / "config" / "supervisor.conf")

	role_cfg = _read_role_settings(force_role=force_role)
	is_cloud = role_cfg["is_cloud"]
	preserve_dev = False if skip_dev_preservation_check else _should_preserve_queues_on_shared_dev_bench(
		bench_dir, is_cloud
	)

	cfg_changed, updated_cfg = _reconcile_common_site_config(
		cfg_file,
		is_cloud=is_cloud,
		stage2_workers=role_cfg["stage2_worker_count"],
		stage3_workers=role_cfg["stage3_worker_count"],
		gunicorn_workers=role_cfg["gunicorn_worker_count"],
		preserve_dev_queues=preserve_dev,
	)
	proc_changed = _reconcile_procfile(
		proc_file,
		is_cloud=is_cloud,
		preserve_dev_queues=preserve_dev,
	)
	sup_status = inspect_supervisor_drift(
		sup_file,
		is_cloud=is_cloud,
		stage2_workers=role_cfg["stage2_worker_count"],
		stage3_workers=role_cfg["stage3_worker_count"],
	)

	bench_user = updated_cfg.get("frappe_user") or "frappe"
	bench_name = bench_dir.name or "frappe-bench"
	privileged_commands: list[str] = []
	if sup_status.get("supervisor_sync_required") or (cfg_changed and sup_status.get("supervisor_conf_present")):
		privileged_commands = [
			f"sudo bench setup supervisor --user {bench_user} --yes",
			"sudo supervisorctl reread",
			"sudo supervisorctl update",
			f"sudo supervisorctl restart {bench_name}-workers:",
		]

	result = {
		"role": role_cfg["role"],
		"is_cloud": is_cloud,
		"common_site_config_updated": cfg_changed,
		"procfile_updated": proc_changed,
		"preserve_dev_queues": preserve_dev,
		"workers_configured": list((updated_cfg.get("workers") or {}).keys()),
		"supervisor_conf_present": sup_status["supervisor_conf_present"],
		"supervisor_sync_required": sup_status["supervisor_sync_required"] or (
			cfg_changed and sup_status["supervisor_conf_present"]
		),
		"drift_reasons": sup_status["drift_reasons"],
		"privileged_commands": privileged_commands,
		"stage2_target_workers": role_cfg["stage2_worker_count"] if is_cloud else 0,
		"stage3_target_workers": role_cfg["stage3_worker_count"] if is_cloud else 0,
		"gunicorn_target_workers": role_cfg["gunicorn_worker_count"],
	}

	if persist_marker:
		try:
			record_runtime_marker(
				MARKER_DEPLOY_PROCESS_CONFIG,
				json.dumps(
					{
						"role": result["role"],
						"sync_req": result["supervisor_sync_required"],
						"drift": result["drift_reasons"][:5],
						"cmds": privileged_commands,
					},
					separators=(",", ":"),
				)[:950],
			)
		except Exception:
			pass

	return result
