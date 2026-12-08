"""Bench CLI commands for JK Sync role-based worker configuration and live health checks."""

from __future__ import annotations

import json

import click
import frappe
from frappe.commands import pass_context


@click.group("jk-sync")
def jk_sync_group():
	"""Manage JK Sync worker deployment and live monitoring."""


@jk_sync_group.command("sync-workers")
@click.option("--role", type=click.Choice(["cloud", "branch"], case_sensitive=False), default=None)
@pass_context
def sync_workers_cmd(context, role=None):
	"""Reconcile common_site_config.json and Procfile for this node role and check Supervisor drift."""
	from jk_sync.sync.deployment import reconcile_process_config

	for site in context.sites or [None]:
		frappe.init(site=site)
		if site:
			frappe.connect()
		try:
			res = reconcile_process_config(force_role=role.upper() if role else None)
			click.echo(json.dumps(res, indent=2))
			if res.get("supervisor_sync_required"):
				click.secho("\nHost-level Supervisor reload is required:", fg="yellow")
				for cmd in res.get("privileged_commands") or []:
					click.echo(f"  {cmd}")
		finally:
			frappe.destroy()


@jk_sync_group.command("worker-health")
@pass_context
def worker_health_cmd(context):
	"""Print unified Cloud or Branch sync dashboard health & worker heartbeat summary."""
	from jk_sync.sync.dashboard_api import get_branch_dashboard_data, get_cloud_dashboard_data

	for site in context.sites:
		frappe.init(site=site)
		frappe.connect()
		try:
			is_cloud = int(frappe.db.get_single_value("Branch Sync Config", "is_cloud") or 0) == 1
			data = (
				get_cloud_dashboard_data(filters={"force_refresh": 1})
				if is_cloud
				else get_branch_dashboard_data(filters={"force_refresh": 1})
			)
			workers_block = data.get("workers") or data.get("local_workers") or {}
			summary = {
				"site": site,
				"role": "CLOUD" if is_cloud else "BRANCH",
				"overall_health": data.get("overall_health"),
				"workers_summary": workers_block.get("summary"),
				"infrastructure": data.get("infrastructure"),
			}
			click.echo(json.dumps(summary, indent=2, default=str))
		finally:
			frappe.destroy()


commands = [jk_sync_group]
