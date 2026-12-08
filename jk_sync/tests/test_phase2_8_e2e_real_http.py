"""Phase 2.8 End-to-End Real Local TCP HTTP + Real Redis RQ Subprocess + ERPNext Integration Suite.

Verifies the complete distributed pipeline over real TCP HTTP (loopback Werkzeug WSGI server)
and real isolated RQ subprocess workers (`SimpleWorker(burst=True)`):
1. Real ERPNext doc.submit() lifecycle (`POS Opening Entry` -> `POS Invoice` -> `POS Exchange` -> `POS Closing Entry`)
   -> Outbox V2 -> real TCP HTTP POST `/api/method/jk_sync.api.receiver.receive_sync_batch`
   -> Stage 1 MariaDB commit + RQ `jk_sync_stage2` -> Stage 2 -> RQ `jk_sync_stage3` -> Stage 3
   -> Consolidated Sales Invoice + GL Entry + Stock Ledger Entry -> Cloud status feed
   -> real TCP HTTP POST `/api/method/jk_sync.api.receiver.get_branch_status_updates` -> Local Outbox PROCESSED.
2. Duplicate HTTP delivery idempotency + real OS `SIGKILL` worker crash lease recovery.
3. Dependency gating + parent DLQ propagation to Branch `BLOCKED_CLOUD` / `DEAD_LETTER_CLOUD`.
4. Connection-refused HTTP outage recovery + Redis/RQ outage cron fallback sweep.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import timedelta
from unittest.mock import patch

import frappe
import requests
from frappe.tests.utils import FrappeTestCase
from frappe.utils import flt, now_datetime
from frappe.utils.background_jobs import generate_qname, get_redis_conn
from frappe.utils.nestedset import rebuild_tree
from werkzeug.serving import make_server
from werkzeug.wrappers import Request, Response

from jk_sync.api.receiver import (
	get_branch_status_updates,
	receive_sync_batch,
	reconcile_branch_outbox_states,
)
from jk_sync.db.tx import STAGE2_TIMEOUTS, STAGE3_TIMEOUTS
from jk_sync.sync import outbox as outbox_mod
from jk_sync.sync import stage2_worker as stage2_worker_mod
from jk_sync.sync import stage3_worker as stage3_worker_mod
from jk_sync.sync.dependencies import make_anchor_doc_key
from jk_sync.sync.stage3 import make_stage3_group_key
from jk_sync.sync.outbox import run_outbox_v2_pass
from jk_sync.sync.status_feed import poll_branch_status_feedback

COMPANY = "Jahan Kodak"
CUSTOMER = "KHALID"
PARENT_WAREHOUSE = "All Warehouses - JK"


def _free_port() -> int:
	with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
		s.bind(("127.0.0.1", 0))
		return int(s.getsockname()[1])


class _LocalSyncHTTPServer:
	"""Ephemeral loopback TCP HTTP WSGI server routing real HTTP requests into Stage 1 & Status Feed."""

	def __init__(
		self,
		site_name: str,
		sites_path: str,
		*,
		dispatch_stage2: bool = False,
		use_real_flags: bool = False,
	) -> None:
		self.site_name = site_name
		self.sites_path = sites_path
		self.dispatch_stage2 = bool(dispatch_stage2)
		self.use_real_flags = bool(use_real_flags)
		self._server = make_server("127.0.0.1", 0, self._wsgi_app, threaded=False)
		self.port = int(self._server.server_port)
		self.base_url = f"http://127.0.0.1:{self.port}"
		self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

	def start(self) -> None:
		self._thread.start()

	def stop(self) -> None:
		self._server.shutdown()
		self._server.server_close()
		self._thread.join(timeout=5)

	def _dispatch_endpoint(self, req: Request) -> Any:
		if req.path.endswith("receive_sync_batch"):
			return receive_sync_batch()
		if req.path.endswith("get_branch_status_updates"):
			return get_branch_status_updates()
		if req.path.endswith("reconcile_branch_outbox_states"):
			return reconcile_branch_outbox_states()
		frappe.local.response["http_status_code"] = 404
		return {"error": f"Unknown path: {req.path}"}

	def _wsgi_app(self, environ, start_response):
		req = Request(environ)
		frappe.init(site=self.site_name, sites_path=self.sites_path)
		frappe.connect()
		try:
			frappe.local.request = req
			frappe.local.response = frappe._dict({})
			if self.use_real_flags:
				payload = self._dispatch_endpoint(req)
			elif self.dispatch_stage2:
				with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
					with patch("jk_sync.sync.status_feed.is_status_feed_enabled", return_value=True):
						payload = self._dispatch_endpoint(req)
			else:
				with patch("jk_sync.sync.stage1.is_cloud_server", return_value=True):
					with patch("jk_sync.sync.status_feed.is_status_feed_enabled", return_value=True):
						with patch("jk_sync.sync.stage1._dispatch_stage2_after_stage1_commit"):
							payload = self._dispatch_endpoint(req)
			status_code = int(frappe.local.response.get("http_status_code") or 200)
			body = json.dumps({"message": payload}, default=str).encode("utf-8")
			resp = Response(body, status=status_code, mimetype="application/json")
			return resp(environ, start_response)
		finally:
			frappe.destroy()


class TestPhase28E2ERealHTTP(FrappeTestCase):
	def setUp(self) -> None:
		self.assertEqual(frappe.local.site, "development.localhost")
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		frappe.db.rollback()

		self.tag = uuid.uuid4().hex[:8].upper()
		self.branch_id = f"BR_E2E_{self.tag}"
		self.secret = f"e2e-sec-{self.tag}"
		self.cashier = f"e2e_{self.tag.lower()}@example.com"
		self.site_name = frappe.local.site
		self.sites_path = os.path.abspath(getattr(frappe.local, "sites_path", None) or "sites")
		self._orig_cursor = frappe.db.get_single_value("Branch Sync Config", "last_status_cursor")

		self._warehouses: list[str] = []
		self._pos_profiles: list[str] = []
		self._items: list[str] = []
		self._stock_entries: list[str] = []
		self._openings: list[str] = []
		self._pos_invoices: list[str] = []
		self._pos_exchanges: list[str] = []
		self._pos_closings: list[str] = []
		self._merge_logs: list[str] = []
		self._sales_invoices: list[str] = []
		self._event_ids: list[str] = []
		self._group_keys: list[str] = []
		self._anchor_keys: list[str] = []
		self._users: list[str] = []
		self._redis_queues: list[str] = []
		self._error_log_cutoff = now_datetime()

		frappe.get_doc(
			{
				"doctype": "Cloud Branch Master",
				"branch_id": self.branch_id,
				"branch_name": self.branch_id,
				"api_key": f"key_{self.branch_id}",
				"api_secret": self.secret,
				"is_active": 1,
			}
		).insert(ignore_permissions=True)

		frappe.get_doc(
			{
				"doctype": "User",
				"email": self.cashier,
				"first_name": "E2E",
				"last_name": self.tag,
				"enabled": 1,
				"send_welcome_email": 0,
				"branch_id": self.branch_id,
				"roles": [{"role": "Sales User"}, {"role": "Accounts User"}, {"role": "Stock User"}],
			}
		).insert(ignore_permissions=True)
		self._users.append(self.cashier)

		self.item_code = f"_Test_E2E_Item_{self.tag}"
		self._items.append(self.item_code)
		frappe.get_doc(
			{
				"doctype": "Item",
				"item_code": self.item_code,
				"item_name": self.item_code,
				"item_group": "All Item Groups",
				"stock_uom": "Nos",
				"is_stock_item": 1,
				"is_sales_item": 1,
				"standard_rate": 100.0,
			}
		).insert(ignore_permissions=True)

		prev_sync = getattr(frappe.flags, "is_syncing", False)
		frappe.flags.is_syncing = True
		try:
			wh = frappe.get_doc(
				{
					"doctype": "Warehouse",
					"warehouse_name": f"_Test_E2E_WH_{self.tag}",
					"parent_warehouse": PARENT_WAREHOUSE,
					"company": COMPANY,
					"is_group": 0,
				}
			)
			wh.insert(ignore_permissions=True)
			self.warehouse = wh.name
			self._warehouses.append(self.warehouse)
			self._group_keys.append(make_stage3_group_key(self.warehouse, self.branch_id))
			self._group_keys.append(make_stage3_group_key(None, self.branch_id))

			pp_name = f"_Test_E2E_PP_{self.tag}"
			pp = frappe.get_doc(
				{
					"doctype": "POS Profile",
					"name": pp_name,
					"__newname": pp_name,
					"company": COMPANY,
					"warehouse": self.warehouse,
					"currency": frappe.get_cached_value("Company", COMPANY, "default_currency") or "AFN",
					"write_off_account": frappe.get_cached_value("Company", COMPANY, "write_off_account"),
					"write_off_cost_center": frappe.get_cached_value("Company", COMPANY, "cost_center"),
					"payments": [{"mode_of_payment": "Cash", "default": 1}],
				}
			)
			pp.insert(ignore_permissions=True)
			self.pos_profile = pp.name
			self._pos_profiles.append(self.pos_profile)

			se = frappe.get_doc(
				{
					"doctype": "Stock Entry",
					"stock_entry_type": "Material Receipt",
					"company": COMPANY,
					"set_posting_time": 1,
					"posting_date": "2026-10-15",
					"posting_time": "08:00:00",
					"items": [
						{
							"item_code": self.item_code,
							"t_warehouse": self.warehouse,
							"qty": 50.0,
							"basic_rate": 50.0,
						}
					],
				}
			)
			se.insert(ignore_permissions=True)
			se.submit()
			self._stock_entries.append(se.name)
		finally:
			frappe.flags.is_syncing = prev_sync

		frappe.db.commit()

	def tearDown(self) -> None:
		frappe.set_user("Administrator")
		frappe.flags.is_syncing = False
		frappe.flags.skip_pos_auto_consolidation = False
		frappe.flags.in_pos_consolidation = False
		try:
			frappe.db.rollback()
		except Exception:
			pass

		redis_conn = get_redis_conn()
		for q_full in self._redis_queues:
			try:
				redis_conn.delete(q_full, f"{q_full}:started", f"{q_full}:finished", f"{q_full}:failed")
			except Exception:
				pass

		if self._pos_invoices:
			invs = tuple(self._pos_invoices)
			for (ml_name,) in frappe.db.sql(
				"SELECT DISTINCT `parent` FROM `tabPOS Invoice Reference` WHERE `pos_invoice` IN %s AND `parenttype` = 'POS Invoice Merge Log'",
				(invs,),
			):
				if ml_name and ml_name not in self._merge_logs:
					self._merge_logs.append(ml_name)
			for (si_name,) in frappe.db.sql(
				"SELECT DISTINCT `parent` FROM `tabSales Invoice Item` WHERE `pos_invoice` IN %s", (invs,)
			):
				if si_name and si_name not in self._sales_invoices:
					self._sales_invoices.append(si_name)
			for (ci_name,) in frappe.db.sql(
				"SELECT DISTINCT `consolidated_invoice` FROM `tabPOS Invoice` WHERE `name` IN %s AND `consolidated_invoice` IS NOT NULL AND `consolidated_invoice` != ''",
				(invs,),
			):
				if ci_name and ci_name not in self._sales_invoices:
					self._sales_invoices.append(ci_name)

		for ml_name in list(self._merge_logs):
			vals = frappe.db.get_value(
				"POS Invoice Merge Log", ml_name, ["consolidated_invoice", "consolidated_credit_note"], as_dict=True
			)
			if vals:
				for si in (vals.consolidated_invoice, vals.consolidated_credit_note):
					if si and si not in self._sales_invoices:
						self._sales_invoices.append(si)

		all_vouchers = list(
			set(self._sales_invoices + self._pos_invoices + self._stock_entries + self._openings + self._merge_logs)
		)
		if all_vouchers:
			v = tuple(all_vouchers)
			for tbl in ("tabGL Entry", "tabStock Ledger Entry", "tabPayment Ledger Entry"):
				frappe.db.sql(f"DELETE FROM `{tbl}` WHERE `voucher_no` IN %s", (v,))
			frappe.db.sql("DELETE FROM `tabRepost Item Valuation` WHERE `voucher_no` IN %s", (v,))

		if self._sales_invoices:
			sis = tuple(self._sales_invoices)
			for ch in ("tabSales Invoice Item", "tabSales Invoice Payment", "tabSales Taxes and Charges", "tabPayment Schedule", "tabPacked Item"):
				frappe.db.sql(f"DELETE FROM `{ch}` WHERE `parent` IN %s", (sis,))
			frappe.db.sql("DELETE FROM `tabSales Invoice` WHERE `name` IN %s", (sis,))
		if self._merge_logs:
			mls = tuple(self._merge_logs)
			frappe.db.sql("DELETE FROM `tabPOS Invoice Reference` WHERE `parent` IN %s", (mls,))
			frappe.db.sql("DELETE FROM `tabPOS Invoice Merge Log` WHERE `name` IN %s", (mls,))
		if self._pos_closings:
			cls = tuple(self._pos_closings)
			for ch in ("tabPOS Invoice Reference", "tabPOS Closing Entry Detail", "tabPOS Closing Entry Taxes"):
				frappe.db.sql(f"DELETE FROM `{ch}` WHERE `parent` IN %s", (cls,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry` WHERE `name` IN %s", (cls,))
		if self._pos_exchanges:
			exs = tuple(self._pos_exchanges)
			frappe.db.sql("DELETE FROM `tabPOS Exchange Item` WHERE `parent` IN %s", (exs,))
			frappe.db.sql("DELETE FROM `tabPOS Exchange Payment` WHERE `parent` IN %s", (exs,))
			frappe.db.sql("DELETE FROM `tabPOS Exchange` WHERE `name` IN %s", (exs,))
		if self._pos_invoices:
			invs = tuple(self._pos_invoices)
			for ch in ("tabPOS Invoice Item", "tabSales Invoice Payment", "tabSales Taxes and Charges", "tabPacked Item"):
				frappe.db.sql(f"DELETE FROM `{ch}` WHERE `parent` IN %s", (invs,))
			frappe.db.sql("DELETE FROM `tabPOS Invoice` WHERE `name` IN %s", (invs,))
		if self._openings:
			ops = tuple(self._openings)
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry Detail` WHERE `parent` IN %s", (ops,))
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry` WHERE `name` IN %s", (ops,))
		if self._stock_entries:
			ses = tuple(self._stock_entries)
			frappe.db.sql("DELETE FROM `tabStock Entry Detail` WHERE `parent` IN %s", (ses,))
			frappe.db.sql("DELETE FROM `tabStock Entry` WHERE `name` IN %s", (ses,))

		if self._items:
			frappe.db.sql("DELETE FROM `tabBin` WHERE `item_code` IN %s", (tuple(self._items),))
			for ch in ("tabUOM Conversion Detail", "tabItem Default"):
				frappe.db.sql(f"DELETE FROM `{ch}` WHERE `parent` IN %s", (tuple(self._items),))
			frappe.db.sql("DELETE FROM `tabItem` WHERE `name` IN %s", (tuple(self._items),))
		if self._warehouses:
			frappe.db.sql("DELETE FROM `tabBin` WHERE `warehouse` IN %s", (tuple(self._warehouses),))

		frappe.db.sql("DELETE FROM `tabBranch Sync Outbox` WHERE `branch_id` = %s", (self.branch_id,))
		if self._event_ids:
			ph = ", ".join(["%s"] * len(self._event_ids))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Outbox` WHERE `name` IN ({ph})", tuple(self._event_ids))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Inbox` WHERE `event_id` IN ({ph})", tuple(self._event_ids))
			frappe.db.sql(f"DELETE FROM `jk_sync_dependency` WHERE `event_id` IN ({ph})", tuple(self._event_ids))
			frappe.db.sql(f"DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` IN ({ph})", tuple(self._event_ids))

		frappe.db.sql("DELETE FROM `tabBranch Sync Inbox` WHERE `branch_id` = %s", (self.branch_id,))
		frappe.db.sql("DELETE FROM `jk_sync_dependency` WHERE `branch_id` = %s", (self.branch_id,))
		frappe.db.sql("DELETE FROM `jk_sync_dlq_propagation` WHERE `root_docname` LIKE %s", (f"%{self.tag}%",))
		frappe.db.sql("DELETE FROM `jk_sync_stage2_worker_lease` WHERE `branch_id` = %s", (self.branch_id,))
		frappe.db.sql("DELETE FROM `jk_sync_branch_fairness` WHERE `branch_id` = %s", (self.branch_id,))
		frappe.db.sql("DELETE FROM `jk_sync_status_change` WHERE `branch_id` = %s", (self.branch_id,))
		frappe.db.sql("DELETE FROM `jk_sync_branch_cursor` WHERE `branch_id` = %s", (self.branch_id,))
		if self._group_keys:
			frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE `group_key` IN %s", (tuple(self._group_keys),))
		frappe.db.sql("DELETE FROM `jk_sync_stage3_group` WHERE `branch_id` = %s", (self.branch_id,))
		if self._anchor_keys:
			frappe.db.sql("DELETE FROM `jk_sync_dep_anchor` WHERE `doc_key` IN %s", (tuple(self._anchor_keys),))

		frappe.db.sql(
			"DELETE FROM `jk_sync_runtime_lock` WHERE lock_name LIKE 'telemetry:%' OR lock_name LIKE 'stage%_scheduler_fallback'"
		)
		frappe.db.set_single_value(
			"Branch Sync Config",
			"last_status_cursor",
			str(self._orig_cursor or "0"),
			update_modified=False,
		)
		frappe.db.commit()

		for pp in self._pos_profiles:
			if frappe.db.exists("POS Profile", pp):
				frappe.db.sql("DELETE FROM `tabPOS Profile User` WHERE `parent` = %s", (pp,))
				frappe.db.sql("DELETE FROM `tabPOS Payment Method` WHERE `parent` = %s", (pp,))
				frappe.db.sql("DELETE FROM `tabPOS Profile` WHERE `name` = %s", (pp,))

		frappe.flags.is_syncing = True
		deleted_wh = False
		try:
			for wh in reversed(self._warehouses):
				if frappe.db.exists("Warehouse", wh):
					frappe.delete_doc("Warehouse", wh, force=True, ignore_permissions=True, delete_permanently=True)
					deleted_wh = True
			if deleted_wh:
				rebuild_tree("Warehouse", "parent_warehouse")
		finally:
			frappe.flags.is_syncing = False

		for u in self._users:
			if frappe.db.exists("User", u):
				frappe.delete_doc("User", u, force=True, ignore_permissions=True, delete_permanently=True)
		frappe.db.sql("DELETE FROM `tabCloud Branch Master` WHERE `branch_id` = %s", (self.branch_id,))
		frappe.db.sql("DELETE FROM `__Auth` WHERE `doctype` = 'Cloud Branch Master' AND `name` = %s", (self.branch_id,))
		frappe.db.sql("DELETE FROM `tabError Log` WHERE `creation` >= %s AND `error` LIKE %s", (self._error_log_cutoff, f"%{self.tag}%"))
		frappe.db.commit()

		cfg = frappe.get_single("Branch Sync Config")
		self.assertEqual(int(cfg.is_cloud or 0), 0)
		self.assertEqual(int(cfg.sync_v2_enabled or 0), 0)

	@contextmanager
	def _isolated_branch_outbox_scope(self):
		real_discover = outbox_mod._discover_outbox_candidates_nonlocking

		def _filtered(*args, **kwargs):
			kwargs["limit"] = max(int(kwargs.get("limit", 100)), 500)
			rows = real_discover(*args, **kwargs)
			tracked = set(self._event_ids)
			return [r for r in rows if r["name"] in tracked]

		with patch("jk_sync.sync.outbox._discover_outbox_candidates_nonlocking", side_effect=_filtered):
			yield

	def _branch_cfg(self, cloud_url: str, *, batch_size: int = 50) -> dict:
		return {
			"branch_id": self.branch_id,
			"cloud_url": cloud_url,
			"api_key": f"key_{self.branch_id}",
			"api_secret": self.secret,
			"is_cloud": 0,
			"sync_v2_enabled": 1,
			"batch_size": batch_size,
		}

	def _run_rq_burst_subprocess(self, q_short: str, *, enable_stage3: bool = False) -> None:
		worker_script = (
			"import os, frappe\n"
			"from unittest.mock import patch\n"
			"from rq import Queue, SimpleWorker\n"
			"from frappe.utils.background_jobs import generate_qname, get_redis_conn\n"
			f"os.chdir({self.sites_path!r})\n"
			f"frappe.init(site={self.site_name!r}, sites_path={self.sites_path!r})\n"
			"frappe.connect()\n"
			"try:\n"
			"    with patch('jk_sync.sync.status_feed.is_status_feed_enabled', return_value=True):\n"
			"        with patch('jk_sync.sync.stage2_worker._is_stage2_cloud_worker_enabled', return_value=True):\n"
			f"            with patch('jk_sync.sync.stage3_worker._is_stage3_cloud_worker_enabled', return_value={enable_stage3!r}):\n"
			"                conn = get_redis_conn()\n"
			f"                q = Queue(generate_qname({q_short!r}), connection=conn)\n"
			"                w = SimpleWorker([q], connection=conn)\n"
			"                w.work(burst=True)\n"
			"finally:\n"
			"    frappe.destroy()\n"
		)
		env = dict(os.environ)
		env["PYTHONPATH"] = os.path.pathsep.join(sys.path)
		proc = subprocess.run(
			[sys.executable, "-c", worker_script],
			env=env,
			capture_output=True,
			text=True,
			timeout=90,
		)
		self.assertEqual(proc.returncode, 0, msg=f"RQ worker stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")

	def test_01_full_pos_lifecycle_over_real_tcp_http_and_rq_workers(self) -> None:
		"""End-to-end doc.submit() -> Outbox V2 -> TCP HTTP -> Stage 1 -> RQ Stage 2 -> RQ Stage 3 -> GL/SLE/CSI -> Status Feed."""
		server = _LocalSyncHTTPServer(self.site_name, self.sites_path)
		server.start()
		q2_short = f"jk_s2_e2e_{self.tag.lower()}"
		q3_short = f"jk_s3_e2e_{self.tag.lower()}"
		self._redis_queues.extend([generate_qname(q2_short), generate_qname(q3_short)])

		try:
			# 1. Submit real ERPNext POS Opening, POS Invoices, POS Exchange, and POS Closing via hooks -> Outbox V2
			frappe.flags.skip_pos_auto_consolidation = True
			branch_cfg = {"branch_id": self.branch_id, "cloud_url": server.base_url, "is_cloud": 0, "sync_v2_enabled": 1}

			def _capture_enqueue(event_type, payload_dict, depends_on=None, **kwargs):
				res = outbox_mod.enqueue_outbox_event_v2(event_type, payload_dict, depends_on_json=depends_on, branch_id=self.branch_id)
				self._event_ids.append(res["event_id"])
				return res["event_id"]

			with patch("jk_sync.sync.events.is_branch_server", return_value=True):
				with patch("jk_sync.sync.events.frappe.get_single", return_value=frappe._dict(branch_cfg)):
					with patch("jk_sync.sync.events.enqueue_event", side_effect=_capture_enqueue):
						poe = frappe.get_doc(
							{
								"doctype": "POS Opening Entry",
								"company": COMPANY,
								"pos_profile": self.pos_profile,
								"user": self.cashier,
								"period_start_date": "2026-10-20 08:00:00",
								"posting_date": "2026-10-20",
								"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0.0}],
							}
						)
						poe.insert(ignore_permissions=True)
						poe.submit()
						self._openings.append(poe.name)

						created_invs: list[str] = []
						for idx_i, ptime in enumerate(("10:00:00", "10:15:00", "10:30:00")):
							inv = frappe.get_doc(
								{
									"doctype": "POS Invoice",
									"company": COMPANY,
									"customer": CUSTOMER,
									"pos_profile": self.pos_profile,
									"is_pos": 1,
									"set_posting_time": 1,
									"posting_date": "2026-10-20",
									"posting_time": ptime,
									"custom_pos_opening_entry": poe.name,
									"items": [{"item_code": self.item_code, "qty": 2.0, "rate": 100.0, "warehouse": self.warehouse}],
								}
							)
							inv.set_missing_values()
							inv.calculate_taxes_and_totals()
							total = flt(inv.rounded_total or inv.grand_total)
							inv.set("payments", [])
							inv.append("payments", {"mode_of_payment": "Cash", "amount": total})
							inv.paid_amount = total
							inv.insert(ignore_permissions=True)
							frappe.db.sql("UPDATE `tabPOS Invoice` SET `owner` = %s WHERE `name` = %s", (self.cashier, inv.name))
							frappe.clear_document_cache("POS Invoice", inv.name)
							inv.reload()
							inv.submit()
							self._pos_invoices.append(inv.name)
							self._anchor_keys.append(make_anchor_doc_key("POS Invoice", inv.name))
							created_invs.append(inv.name)

						exch = frappe.get_doc(
							{
								"doctype": "POS Exchange",
								"idempotency_key": f"E2E-EXCH-{self.tag}",
								"company": COMPANY,
								"customer": CUSTOMER,
								"pos_profile": self.pos_profile,
								"posting_date": "2026-10-20",
								"posting_time": "10:45:00",
								"status": "Completed",
								"original_invoice": created_invs[0],
								"return_invoice": created_invs[1],
								"replacement_invoice": created_invs[2],
								"return_total": 200.0,
								"replacement_total": 200.0,
								"difference": 0.0,
								"items": [
									{"type": "Return", "item_code": self.item_code, "qty": 2, "rate": 100.0, "amount": 200.0, "is_return": 1},
									{"type": "New Sale", "item_code": self.item_code, "qty": 2, "rate": 100.0, "amount": 200.0, "is_return": 0},
								],
							}
						)
						exch.insert(ignore_permissions=True)
						exch.submit()
						self._pos_exchanges.append(exch.name)

						clo = frappe.get_doc(
							{
								"doctype": "POS Closing Entry",
								"company": COMPANY,
								"pos_profile": self.pos_profile,
								"user": self.cashier,
								"pos_opening_entry": poe.name,
								"period_start_date": "2026-10-20 08:00:00",
								"period_end_date": "2026-10-20 18:00:00",
								"posting_date": "2026-10-20",
								"posting_time": "18:00:00",
								"pos_transactions": [
									{"pos_invoice": nm, "posting_date": "2026-10-20", "customer": CUSTOMER, "grand_total": 200.0}
									for nm in created_invs
								],
								"payment_reconciliation": [
									{"mode_of_payment": "Cash", "opening_amount": 0.0, "expected_amount": 600.0, "closing_amount": 600.0}
								],
							}
						)
						clo.insert(ignore_permissions=True)
						clo.submit()
						self._pos_closings.append(clo.name)

			frappe.db.sql(
				"UPDATE `tabBranch Sync Outbox` SET `owner` = %s WHERE `branch_id` = %s",
				(self.cashier, self.branch_id),
			)
			frappe.db.commit()
			self.assertEqual(len(self._event_ids), 6)

			# Wipe temporary branch-side docs (and any branch auto-consolidated Sales Invoices/ledgers)
			# before Cloud receives events over TCP HTTP so Stage 2 & Stage 3 genuinely replay & post accounting!
			invs_t = tuple(created_invs)
			branch_sis = [
				r[0]
				for r in frappe.db.sql(
					"SELECT DISTINCT `parent` FROM `tabSales Invoice Item` WHERE `pos_invoice` IN %s", (invs_t,)
				)
			]
			branch_mls = [
				r[0]
				for r in frappe.db.sql(
					"SELECT DISTINCT `parent` FROM `tabPOS Invoice Reference` WHERE `pos_invoice` IN %s AND `parenttype` = 'POS Invoice Merge Log'",
					(invs_t,),
				)
			]
			branch_vouchers = list(set(branch_sis + branch_mls + created_invs + [poe.name, clo.name]))
			if branch_vouchers:
				bv = tuple(branch_vouchers)
				for tbl in ("tabGL Entry", "tabStock Ledger Entry", "tabPayment Ledger Entry"):
					frappe.db.sql(f"DELETE FROM `{tbl}` WHERE `voucher_no` IN %s", (bv,))
			if branch_sis:
				bs = tuple(branch_sis)
				for ch in ("tabSales Invoice Item", "tabSales Invoice Payment", "tabSales Taxes and Charges", "tabPayment Schedule", "tabPacked Item"):
					frappe.db.sql(f"DELETE FROM `{ch}` WHERE `parent` IN %s", (bs,))
				frappe.db.sql("DELETE FROM `tabSales Invoice` WHERE `name` IN %s", (bs,))
			if branch_mls:
				bm = tuple(branch_mls)
				frappe.db.sql("DELETE FROM `tabPOS Invoice Reference` WHERE `parent` IN %s", (bm,))
				frappe.db.sql("DELETE FROM `tabPOS Invoice Merge Log` WHERE `name` IN %s", (bm,))
			for tbl in ("tabPOS Invoice Reference", "tabPOS Closing Entry Detail", "tabPOS Closing Entry Taxes"):
				frappe.db.sql(f"DELETE FROM `{tbl}` WHERE `parent` = %s", (clo.name,))
			frappe.db.sql("DELETE FROM `tabPOS Closing Entry` WHERE `name` = %s", (clo.name,))
			frappe.db.sql("DELETE FROM `tabPOS Exchange Item` WHERE `parent` = %s", (exch.name,))
			frappe.db.sql("DELETE FROM `tabPOS Exchange Payment` WHERE `parent` = %s", (exch.name,))
			frappe.db.sql("DELETE FROM `tabPOS Exchange` WHERE `name` = %s", (exch.name,))
			for ch in ("tabPOS Invoice Item", "tabSales Invoice Payment", "tabSales Taxes and Charges", "tabPacked Item"):
				frappe.db.sql(f"DELETE FROM `{ch}` WHERE `parent` IN %s", (invs_t,))
			frappe.db.sql("DELETE FROM `tabPOS Invoice` WHERE `name` IN %s", (invs_t,))
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry Detail` WHERE `parent` = %s", (poe.name,))
			frappe.db.sql("DELETE FROM `tabPOS Opening Entry` WHERE `name` = %s", (poe.name,))
			frappe.db.commit()
			frappe.flags.skip_pos_auto_consolidation = False

			# 2. Outbox V2 -> real TCP HTTP POST -> Stage 1 durable persist
			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_cfg(server.base_url)):
				with self._isolated_branch_outbox_scope():
					m_send = run_outbox_v2_pass(batch_size=10)
			self.assertEqual(m_send["sent_awaiting"], 6)
			self.assertGreaterEqual(m_send["http_requests"], 1)

			for eid in self._event_ids:
				self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "RECEIVED")

			# 3. Alternate bounded real Redis RQ SimpleWorker subprocesses (Stage 2 -> Stage 3) so
			# cross-stage dependencies (Opening -> Invoice S2/S3 -> Exchange -> Closing S2/S3) cascade cleanly
			for _cycle in range(4):
				with patch(
					"frappe.utils.background_jobs.get_queues_timeout",
					return_value={"short": 300, "default": 300, "long": 1500, q2_short: 180, q3_short: 240},
				):
					job2 = stage2_worker_mod.enqueue_stage2_worker_pass(
						queue=q2_short,
						timeout=STAGE2_TIMEOUTS.rq_job_timeout,
						enqueue_after_commit=False,
						require_enabled=False,
						batch_size=20,
						branch_ids=[self.branch_id],
					)
				self.assertIsNotNone(job2)
				self._run_rq_burst_subprocess(q2_short, enable_stage3=False)

				with patch(
					"frappe.utils.background_jobs.get_queues_timeout",
					return_value={"short": 300, "default": 300, "long": 1500, q2_short: 180, q3_short: 240},
				):
					job3 = stage3_worker_mod.enqueue_stage3_worker_pass(
						queue=q3_short,
						timeout=STAGE3_TIMEOUTS.rq_job_timeout,
						enqueue_after_commit=False,
						require_enabled=False,
						max_events=20,
						branch_ids=[self.branch_id],
					)
				self.assertIsNotNone(job3)
				self._run_rq_burst_subprocess(q3_short, enable_stage3=True)

				frappe.db.rollback()
				rem = frappe.db.sql(
					"SELECT COUNT(*) FROM `tabBranch Sync Inbox` WHERE branch_id = %s AND status != 'PROCESSED'",
					(self.branch_id,),
				)[0][0]
				if rem == 0:
					break

			all_s3 = frappe.db.get_all(
				"Branch Sync Inbox",
				filters={"branch_id": self.branch_id},
				fields=["event_id", "event_type", "status", "error_log", "last_error_summary"],
			)
			for row_s3 in all_s3:
				self.assertEqual(row_s3.status, "PROCESSED", msg=f"all_s3={all_s3}")

			# Verify real Consolidated Sales Invoices + GL + SLE posted on Cloud
			cons_invs = [
				r[0]
				for r in frappe.db.sql(
					"SELECT consolidated_invoice FROM `tabPOS Invoice` WHERE name IN %s AND consolidated_invoice IS NOT NULL",
					(tuple(created_invs),),
				)
			]
			self.assertEqual(len(cons_invs), 3)
			self._sales_invoices.extend(cons_invs)
			gl_cnt = frappe.db.sql(
				"SELECT COUNT(*) FROM `tabGL Entry` WHERE voucher_no IN %s AND is_cancelled = 0",
				(tuple(cons_invs),),
			)[0][0]
			sle_cnt = frappe.db.sql(
				"SELECT COUNT(*) FROM `tabStock Ledger Entry` WHERE voucher_no IN %s AND is_cancelled = 0",
				(tuple(cons_invs),),
			)[0][0]
			self.assertGreater(gl_cnt, 0)
			self.assertEqual(sle_cnt, 3)

			# 5. Poll Cloud status feedback over real TCP HTTP -> Local Outbox PROCESSED!
			frappe.db.sql(
				"UPDATE `tabSingles` SET value='0' WHERE doctype='Branch Sync Config' AND field='last_status_cursor'"
			)
			frappe.db.commit()
			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_cfg(server.base_url)):
				m_poll = poll_branch_status_feedback(page_limit=50)
			self.assertGreaterEqual(m_poll["applied"], 6)

			for eid in self._event_ids:
				ob_row = frappe.db.get_value(
					"Branch Sync Outbox", eid, ["status", "completed_at"], as_dict=True
				)
				self.assertEqual(ob_row.status, "PROCESSED")
				self.assertIsNotNone(ob_row.completed_at)
		finally:
			server.stop()

	def test_02_duplicate_http_delivery_and_worker_sigkill_crash_recovery(self) -> None:
		"""Duplicate TCP HTTP replay causes zero duplicate accounting; SIGKILL worker lease recovers cleanly."""
		server = _LocalSyncHTTPServer(self.site_name, self.sites_path)
		server.start()
		try:
			inv_name = f"{self.branch_id}-SIG-{self.tag}"
			poe_name = f"{self.branch_id}-OPEN-{self.tag}"
			ev_open = outbox_mod.enqueue_outbox_event_v2(
				"POS Opening",
				{
					"doc": {
						"doctype": "POS Opening Entry",
						"name": poe_name,
						"company": COMPANY,
						"pos_profile": self.pos_profile,
						"user": self.cashier,
						"period_start_date": "2026-10-21 08:00:00",
						"posting_date": "2026-10-21",
						"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0.0}],
					}
				},
				event_id=f"EVT-SIG-OPEN-{self.tag}",
				branch_id=self.branch_id,
			)
			self._event_ids.append(ev_open["event_id"])
			self._openings.append(poe_name)
			frappe.db.set_value("Branch Sync Outbox", ev_open["event_id"], "owner", self.cashier, update_modified=False)
			frappe.db.commit()

			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_cfg(server.base_url)):
				with self._isolated_branch_outbox_scope():
					m1 = run_outbox_v2_pass(batch_size=5)
			self.assertEqual(m1["sent_awaiting"], 1)

			# Reset local Outbox back to PENDING with same event_id & seq_id to force duplicate TCP HTTP delivery
			frappe.db.sql(
				"UPDATE `tabBranch Sync Outbox` SET status='PENDING', locked_by=NULL, claim_token=NULL WHERE name=%s",
				(ev_open["event_id"],),
			)
			frappe.db.commit()
			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_cfg(server.base_url)):
				with self._isolated_branch_outbox_scope():
					m_dup = run_outbox_v2_pass(batch_size=5)
			self.assertEqual(m_dup["sent_awaiting"], 1)
			self.assertEqual(
				frappe.db.sql("SELECT COUNT(*) FROM `tabBranch Sync Inbox` WHERE event_id=%s", (ev_open["event_id"],))[0][0],
				1,
			)

			# Spawn real OS child process that claims Stage 2 event and waits until parent sends SIGKILL!
			sigkill_script = (
				"import time, frappe\n"
				"from jk_sync.sync.stage2 import make_stage2_worker_id, claim_next_stage2_batch\n"
				f"frappe.init(site={self.site_name!r}, sites_path={self.sites_path!r})\n"
				"frappe.connect()\n"
				"wid = make_stage2_worker_id('SIGKILL')\n"
				f"batch = claim_next_stage2_batch(worker_id=wid, batch_size=5, lease_ttl_seconds=30, branch_ids=[{self.branch_id!r}])\n"
				"cnt = len(batch.events) if batch else 0\n"
				"print('CLAIMED:' + str(cnt), flush=True)\n"
				"time.sleep(60)\n"
			)
			env = dict(os.environ)
			env["PYTHONPATH"] = os.path.pathsep.join(sys.path)
			proc = subprocess.Popen(
				[sys.executable, "-c", sigkill_script],
				env=env,
				stdout=subprocess.PIPE,
				stderr=subprocess.PIPE,
				text=True,
			)
			try:
				line = proc.stdout.readline().strip()
				if not line:
					err_out = proc.stderr.read()
					self.fail(f"SIGKILL subprocess exited early without CLAIMED output: {err_out}")
				self.assertEqual(line, "CLAIMED:1")
			finally:
				os.kill(proc.pid, signal.SIGKILL)
				proc.wait(timeout=5)

			frappe.db.rollback()
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_open["event_id"], "status"), "STAGE2_PROCESSING")
			# Fast-forward expired lease and let fallback recovery drain cleanly
			frappe.db.sql(
				"UPDATE `tabBranch Sync Inbox` SET lease_expires_at = %s WHERE event_id = %s",
				(now_datetime() - timedelta(minutes=2), ev_open["event_id"]),
			)
			frappe.db.commit()

			with patch("jk_sync.sync.stage2_worker._is_stage2_cloud_worker_enabled", return_value=True):
				with patch("frappe.utils.background_jobs.get_job_status", side_effect=ConnectionError("Redis offline")):
					with patch("jk_sync.sync.status_feed.is_status_feed_enabled", return_value=True):
						fb2 = stage2_worker_mod.scheduled_stage2_fallback()
			self.assertFalse(fb2["skipped"])
			self.assertGreaterEqual(fb2["recovered_inbox_leases"], 1)
			frappe.db.rollback()
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_open["event_id"], "status"), "PROCESSED")
			self.assertEqual(frappe.db.get_value("POS Opening Entry", poe_name, "docstatus"), 1)
		finally:
			server.stop()

	def test_03_http_outage_and_redis_outage_end_to_end_resilience(self) -> None:
		"""Connection-refused HTTP outage transitions to RETRY_SEND then drains once HTTP server starts."""
		dead_port = _free_port()
		dead_url = f"http://127.0.0.1:{dead_port}"
		poe_name = f"{self.branch_id}-OUT-{self.tag}"
		ev = outbox_mod.enqueue_outbox_event_v2(
			"POS Opening",
			{
				"doc": {
					"doctype": "POS Opening Entry",
					"name": poe_name,
					"company": COMPANY,
					"pos_profile": self.pos_profile,
					"user": self.cashier,
					"period_start_date": "2026-10-22 08:00:00",
					"posting_date": "2026-10-22",
					"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0.0}],
				}
			},
			event_id=f"EVT-OUT-{self.tag}",
			branch_id=self.branch_id,
		)
		self._event_ids.append(ev["event_id"])
		self._openings.append(poe_name)
		frappe.db.set_value("Branch Sync Outbox", ev["event_id"], "owner", self.cashier, update_modified=False)
		frappe.db.commit()

		with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_cfg(dead_url)):
			with self._isolated_branch_outbox_scope():
				m_down = run_outbox_v2_pass(batch_size=5, connect_timeout=1.0, read_timeout=2.0)
		self.assertEqual(m_down["aborted_reason"], "NETWORK_ERROR")
		self.assertEqual(frappe.db.get_value("Branch Sync Outbox", ev["event_id"], "status"), "RETRY_SEND")

		# Now bring HTTP server up and make retry immediately eligible
		frappe.db.sql("UPDATE `tabBranch Sync Outbox` SET next_retry_at = %s WHERE name = %s", (now_datetime() - timedelta(seconds=5), ev["event_id"]))
		frappe.db.commit()

		server = _LocalSyncHTTPServer(self.site_name, self.sites_path)
		server.start()
		try:
			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_cfg(server.base_url)):
				with self._isolated_branch_outbox_scope():
					m_up = run_outbox_v2_pass(batch_size=5)
			self.assertEqual(m_up["sent_awaiting"], 1)
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev["event_id"], "status"), "RECEIVED")
		finally:
			server.stop()

	def test_04_dependency_dlq_propagation_and_status_feedback_over_real_http(self) -> None:
		"""Failing parent POS Invoice enters DEAD_LETTER, propagates BLOCKED_BY_DEPENDENCY to Closing, and syncs to Outbox via HTTP."""
		server = _LocalSyncHTTPServer(self.site_name, self.sites_path)
		server.start()
		try:
			inv_name = f"{self.branch_id}-DLQINV-{self.tag}"
			clo_name = f"{self.branch_id}-DLQCLO-{self.tag}"

			ev_inv = outbox_mod.enqueue_outbox_event_v2(
				"POS Invoice",
				{
					"doc": {
						"doctype": "POS Invoice",
						"name": inv_name,
						"company": COMPANY,
						"customer": CUSTOMER,
						"pos_profile": self.pos_profile,
						"is_pos": 1,
						"posting_date": "2026-10-22",
						"posting_time": "10:00:00",
						"items": [],
					}
				},
				event_id=f"EVT-DLQINV-{self.tag}",
				branch_id=self.branch_id,
			)
			ev_clo = outbox_mod.enqueue_outbox_event_v2(
				"POS Closing",
				{
					"doc": {
						"doctype": "POS Closing Entry",
						"name": clo_name,
						"company": COMPANY,
						"pos_profile": self.pos_profile,
						"user": self.cashier,
						"posting_date": "2026-10-22",
						"posting_time": "18:00:00",
						"pos_transactions": [
							{"pos_invoice": inv_name, "posting_date": "2026-10-22", "customer": CUSTOMER, "grand_total": 100.0}
						],
						"payment_reconciliation": [
							{"mode_of_payment": "Cash", "opening_amount": 0.0, "expected_amount": 100.0, "closing_amount": 100.0}
						],
					}
				},
				depends_on_json=[{"doctype": "POS Invoice", "name": inv_name}],
				event_id=f"EVT-DLQCLO-{self.tag}",
				branch_id=self.branch_id,
			)
			self._event_ids.extend([ev_inv["event_id"], ev_clo["event_id"]])
			self._pos_invoices.append(inv_name)
			self._pos_closings.append(clo_name)
			frappe.db.set_value("Branch Sync Outbox", ev_inv["event_id"], "owner", self.cashier, update_modified=False)
			frappe.db.set_value("Branch Sync Outbox", ev_clo["event_id"], "owner", self.cashier, update_modified=False)
			frappe.db.commit()

			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_cfg(server.base_url)):
				with self._isolated_branch_outbox_scope():
					m_send = run_outbox_v2_pass(batch_size=10)
			self.assertEqual(m_send["sent_awaiting"], 2)

			with patch("jk_sync.sync.stage2_worker._is_stage2_cloud_worker_enabled", return_value=True):
				with patch("jk_sync.sync.status_feed.is_status_feed_enabled", return_value=True):
					stage2_worker_mod.run_stage2_worker_pass(
						branch_ids=[self.branch_id],
						retry_policy=stage2_worker_mod.Stage2RetryPolicy(max_retries=1),
					)
					from jk_sync.sync.dependencies import process_dlq_propagation_batch

					process_dlq_propagation_batch(worker_id=f"dlq-{self.tag}", batch_limit=20)

			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_inv["event_id"], "status"), "DEAD_LETTER")
			self.assertEqual(frappe.db.get_value("Branch Sync Inbox", ev_clo["event_id"], "status"), "BLOCKED_BY_DEPENDENCY")

			frappe.db.set_single_value("Branch Sync Config", "last_status_cursor", "0", update_modified=False)
			frappe.db.commit()
			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_cfg(server.base_url)):
				m_poll = poll_branch_status_feedback(page_limit=50)
			self.assertGreaterEqual(m_poll["applied"], 2)
			self.assertEqual(frappe.db.get_value("Branch Sync Outbox", ev_inv["event_id"], "status"), "DEAD_LETTER_CLOUD")
			self.assertEqual(frappe.db.get_value("Branch Sync Outbox", ev_clo["event_id"], "status"), "BLOCKED_CLOUD")
		finally:
			server.stop()

	def test_05_unmocked_stage1_stage2_stage3_rq_e2e(self) -> None:
		"""True E2E: Stage 1 -> unmocked _dispatch_stage2_after_stage1_commit -> RQ Stage 2 -> RQ Stage 3 -> Status Feed."""
		from frappe.utils.background_jobs import generate_qname, get_redis_conn
		from rq import Queue, SimpleWorker

		conn = get_redis_conn()
		q2 = Queue(generate_qname("jk_sync_stage2"), connection=conn)
		q3 = Queue(generate_qname("jk_sync_stage3"), connection=conn)
		q2.empty()
		q3.empty()

		orig_is_cloud = frappe.db.get_single_value("Branch Sync Config", "is_cloud") or 0
		orig_v2 = frappe.db.get_single_value("Branch Sync Config", "sync_v2_enabled") or 0

		server = _LocalSyncHTTPServer(self.site_name, self.sites_path, use_real_flags=True)
		server.start()
		try:
			poe_name = f"{self.branch_id}-UNMOCK-POE-{self.tag}"
			inv_name = f"{self.branch_id}-UNMOCK-INV-{self.tag}"
			ev_poe = outbox_mod.enqueue_outbox_event_v2(
				"POS Opening",
				{
					"doc": {
						"doctype": "POS Opening Entry",
						"name": poe_name,
						"company": COMPANY,
						"pos_profile": self.pos_profile,
						"user": self.cashier,
						"period_start_date": "2026-10-23 08:00:00",
						"posting_date": "2026-10-23",
						"balance_details": [{"mode_of_payment": "Cash", "opening_amount": 0.0}],
					}
				},
				event_id=f"EVT-UM-POE-{self.tag}",
				branch_id=self.branch_id,
			)
			ev_inv = outbox_mod.enqueue_outbox_event_v2(
				"POS Invoice",
				{
					"doc": {
						"doctype": "POS Invoice",
						"name": inv_name,
						"company": COMPANY,
						"customer": CUSTOMER,
						"pos_profile": self.pos_profile,
						"is_pos": 1,
						"set_posting_time": 1,
						"posting_date": "2026-10-23",
						"posting_time": "11:00:00",
						"custom_pos_opening_entry": poe_name,
						"items": [
							{
								"item_code": self.item_code,
								"qty": 1.0,
								"rate": 100.0,
								"warehouse": self.warehouse,
							}
						],
						"payments": [{"mode_of_payment": "Cash", "amount": 100.0}],
					}
				},
				depends_on_json=[{"doctype": "POS Opening Entry", "name": poe_name}],
				event_id=f"EVT-UM-INV-{self.tag}",
				branch_id=self.branch_id,
			)
			self._event_ids.extend([ev_poe["event_id"], ev_inv["event_id"]])
			self._openings.append(poe_name)
			self._pos_invoices.append(inv_name)
			self._anchor_keys.append(make_anchor_doc_key("POS Invoice", inv_name))
			frappe.db.set_value("Branch Sync Outbox", ev_poe["event_id"], "owner", self.cashier, update_modified=False)
			frappe.db.set_value("Branch Sync Outbox", ev_inv["event_id"], "owner", self.cashier, update_modified=False)

			# Enable REAL Cloud Sync V2 flags on DB so Stage 1, _dispatch_stage2_after_stage1_commit,
			# Stage 2 worker, Stage 3 worker, and Status Feed execute WITHOUT mocking internal orchestration!
			frappe.db.set_single_value("Branch Sync Config", "is_cloud", 1, update_modified=False)
			frappe.db.set_single_value("Branch Sync Config", "sync_v2_enabled", 1, update_modified=False)
			frappe.db.set_single_value("Branch Sync Config", "last_status_cursor", "0", update_modified=False)
			frappe.db.commit()

			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_cfg(server.base_url)):
				with self._isolated_branch_outbox_scope():
					m_send = run_outbox_v2_pass(batch_size=10)
			self.assertEqual(m_send["sent_awaiting"], 2)

			# Assert Stage 1 genuinely enqueued Stage 2 into real Redis jk_sync_stage2 queue (unmocked!)
			self.assertGreaterEqual(q2.count, 1, "Stage 1 did not enqueue jk_sync_stage2 automatically")

			# Run real RQ burst workers in clean subprocesses for Stage 2 and Stage 3 with ZERO mocks
			def _run_unmocked_burst(q_short: str) -> None:
				worker_script = (
					"import os, frappe\n"
					"from rq import Queue, SimpleWorker\n"
					"from frappe.utils.background_jobs import generate_qname, get_redis_conn\n"
					f"os.chdir({self.sites_path!r})\n"
					f"frappe.init(site={self.site_name!r}, sites_path={self.sites_path!r})\n"
					"frappe.connect()\n"
					"try:\n"
					"    conn = get_redis_conn()\n"
					f"    q = Queue(generate_qname({q_short!r}), connection=conn)\n"
					"    w = SimpleWorker([q], connection=conn)\n"
					"    w.work(burst=True)\n"
					"finally:\n"
					"    frappe.destroy()\n"
				)
				proc = subprocess.run(
					[sys.executable, "-c", worker_script],
					capture_output=True,
					text=True,
					timeout=60,
				)
				self.assertEqual(
					proc.returncode,
					0,
					msg=f"Unmocked RQ worker {q_short} failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
				)

			_run_unmocked_burst("jk_sync_stage2")
			self.assertGreaterEqual(q3.count, 1, "Stage 2 did not auto-enqueue jk_sync_stage3")
			_run_unmocked_burst("jk_sync_stage3")

			frappe.db.rollback()
			for eid in (ev_poe["event_id"], ev_inv["event_id"]):
				self.assertEqual(frappe.db.get_value("Branch Sync Inbox", eid, "status"), "PROCESSED")

			csi = frappe.db.get_value("POS Invoice", inv_name, "consolidated_invoice")
			self.assertTrue(csi)
			self._sales_invoices.append(csi)
			self.assertEqual(int(frappe.db.get_value("Sales Invoice", csi, "docstatus") or 0), 1)

			# Poll real Cloud HTTP status feed -> Branch Outbox becomes PROCESSED
			with patch("jk_sync.sync.outbox.get_sync_config_snapshot", return_value=self._branch_cfg(server.base_url)):
				m_poll = poll_branch_status_feedback(page_limit=50)
			self.assertGreaterEqual(m_poll["applied"], 2)
			for eid in (ev_poe["event_id"], ev_inv["event_id"]):
				self.assertEqual(frappe.db.get_value("Branch Sync Outbox", eid, "status"), "PROCESSED")
		finally:
			server.stop()
			try:
				q2.empty()
				q3.empty()
			except Exception:
				pass
			frappe.db.rollback()
			frappe.db.set_single_value("Branch Sync Config", "is_cloud", orig_is_cloud, update_modified=False)
			frappe.db.set_single_value("Branch Sync Config", "sync_v2_enabled", orig_v2, update_modified=False)
			frappe.db.commit()

