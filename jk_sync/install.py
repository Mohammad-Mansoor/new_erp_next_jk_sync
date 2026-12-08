import frappe
from frappe.utils.scheduler import enable_scheduler

from jk_sync.db.schema import ensure_sync_v2_schema


def _enable_scheduler_safely() -> None:
	try:
		enable_scheduler()
	except Exception:
		frappe.logger("jk_sync").warning(
			"Failed to enable Frappe scheduler during jk_sync install/migrate hook",
			exc_info=True,
		)


def _reconcile_process_config_safely() -> None:
	try:
		from jk_sync.sync.deployment import reconcile_process_config

		res = reconcile_process_config()
		if res.get("supervisor_sync_required"):
			cmds = " && ".join(res.get("privileged_commands") or [])
			frappe.logger("jk_sync").warning(
				"JK Sync process configuration updated for role=%s; run privileged host reload: %s",
				res.get("role"),
				cmds,
			)
	except Exception:
		frappe.logger("jk_sync").warning(
			"Failed to reconcile role-based worker configuration during install/migrate",
			exc_info=True,
		)


def after_install() -> None:
	_enable_scheduler_safely()
	ensure_sync_v2_schema()
	_reconcile_process_config_safely()


def after_migrate() -> None:
	_enable_scheduler_safely()
	ensure_sync_v2_schema()
	_reconcile_process_config_safely()

