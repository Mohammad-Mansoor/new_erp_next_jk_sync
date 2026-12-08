import json
import os
import threading
import time
import unittest
import uuid
from unittest.mock import patch

import frappe
import pymysql
from jk_sync.api.receiver import receive_sync_event
from jk_sync.sync.master_data import customer_before_rename
from jk_sync.sync.outbox import enqueue_event, process_outbox

# Global counter to track business handler executions
HANDLER_EXECUTIONS = 0
HANDLER_LOCK = threading.Lock()


def mock_handle_pos_invoice(payload):
	global HANDLER_EXECUTIONS
	with HANDLER_LOCK:
		HANDLER_EXECUTIONS += 1
	time.sleep(0.2)


class TestJKSyncExtended(unittest.TestCase):
	@classmethod
	def setUpClass(cls):
		frappe.flags.in_test = True
		cls._site_name = frappe.local.site
		cls._sites_path = getattr(frappe.local, "sites_path", None) or os.path.abspath("sites")

	def setUp(self):
		global HANDLER_EXECUTIONS
		HANDLER_EXECUTIONS = 0
		frappe.db.rollback()
		self._created_event_ids = []
		self._created_merge_uuids = []

	def tearDown(self):
		try:
			frappe.db.rollback()
		except Exception:
			pass
		if self._created_event_ids:
			ph = ", ".join(["%s"] * len(self._created_event_ids))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Inbox` WHERE event_id IN ({ph})", tuple(self._created_event_ids))
			frappe.db.sql(f"DELETE FROM `tabBranch Sync Outbox` WHERE name IN ({ph})", tuple(self._created_event_ids))
		if self._created_merge_uuids:
			ph = ", ".join(["%s"] * len(self._created_merge_uuids))
			frappe.db.sql(
				f"DELETE FROM `tabCustomer Merge Log` WHERE old_customer_uuid IN ({ph})",
				tuple(self._created_merge_uuids),
			)
		frappe.db.commit()

	def _simulate_http_request(self, event_id, payload_hash, event_type="POS Invoice", spawn_thread=False):
		if spawn_thread:
			frappe.init(site=self._site_name, sites_path=self._sites_path)
			frappe.connect()

		claim_token = str(uuid.uuid4())
		try:
			try:
				frappe.db.sql(
					"""
					INSERT INTO `tabBranch Sync Inbox`
					(name, event_id, payload_hash, branch_id, status, claim_token, locked_at, creation, modified)
					VALUES (%s, %s, %s, 'BR01', 'PROCESSING', %s, NOW(), NOW(), NOW())
					""",
					(event_id, event_id, payload_hash, claim_token),
				)
				frappe.db.commit()
			except (frappe.exceptions.DuplicateEntryError, pymysql.err.IntegrityError) as exc:
				if isinstance(exc, pymysql.err.IntegrityError) and exc.args and int(exc.args[0]) != 1062:
					raise
				frappe.db.rollback()
				existing = frappe.db.sql(
					"SELECT status, payload_hash, locked_at FROM `tabBranch Sync Inbox` WHERE event_id = %s FOR UPDATE",
					(event_id,),
					as_dict=True,
				)
				if existing:
					existing_doc = existing[0]
					if existing_doc.payload_hash != payload_hash:
						frappe.db.commit()
						return "PERMANENT_FAILED_HASH"
					if existing_doc.status == "PROCESSED":
						frappe.db.commit()
						return "DUPLICATE_ACK"
					if existing_doc.status == "PROCESSING":
						frappe.db.commit()
						return "RETRYABLE_FAILED_LOCKED"

			frappe.db.savepoint("sync")
			mock_handle_pos_invoice({})

			frappe.db.sql("UPDATE `tabBranch Sync Inbox` SET status = 'PROCESSED' WHERE event_id = %s", (event_id,))
			frappe.db.commit()
			return "PROCESSED"
		finally:
			if spawn_thread:
				frappe.destroy()

	def test_01_inbox_concurrency_same_payload(self):
		"""Simulate 3 concurrent requests. Only 1 must execute the handler."""
		event_id = str(uuid.uuid4())
		self._created_event_ids.append(event_id)
		payload_hash = "H1"

		results = []
		errors = []
		lock = threading.Lock()

		def worker():
			try:
				res = self._simulate_http_request(event_id, payload_hash, spawn_thread=True)
				with lock:
					results.append(res)
			except Exception as exc:
				with lock:
					errors.append(repr(exc))

		threads = [threading.Thread(target=worker) for _ in range(3)]
		for t in threads:
			t.start()
		for t in threads:
			t.join(timeout=15)

		self.assertEqual(errors, [])
		self.assertEqual(HANDLER_EXECUTIONS, 1)
		self.assertEqual(results.count("PROCESSED"), 1)
		self.assertTrue(results.count("RETRYABLE_FAILED_LOCKED") >= 1 or results.count("DUPLICATE_ACK") >= 1)

	def test_02_inbox_concurrency_diff_payload(self):
		"""Simulate 2 concurrent requests with different payloads."""
		event_id = str(uuid.uuid4())
		self._created_event_ids.append(event_id)

		results = []
		errors = []
		lock = threading.Lock()

		def worker(h):
			try:
				res = self._simulate_http_request(event_id, h, spawn_thread=True)
				with lock:
					results.append(res)
			except Exception as exc:
				with lock:
					errors.append(repr(exc))

		t1 = threading.Thread(target=worker, args=("H1",))
		t2 = threading.Thread(target=worker, args=("H2",))

		t1.start()
		time.sleep(0.05)
		t2.start()

		t1.join(timeout=15)
		t2.join(timeout=15)

		self.assertEqual(errors, [])
		self.assertEqual(HANDLER_EXECUTIONS, 1)
		self.assertIn("PERMANENT_FAILED_HASH", results)

	def test_03_inbox_lost_ack(self):
		event_id = str(uuid.uuid4())
		self._created_event_ids.append(event_id)
		res1 = self._simulate_http_request(event_id, "H1", spawn_thread=False)
		self.assertEqual(res1, "PROCESSED")
		self.assertEqual(HANDLER_EXECUTIONS, 1)

		res2 = self._simulate_http_request(event_id, "H1", spawn_thread=False)
		self.assertEqual(res2, "DUPLICATE_ACK")
		self.assertEqual(HANDLER_EXECUTIONS, 1)

	def test_04_customer_merge_cycles(self):
		uid = str(uuid.uuid4())[:8]
		A = f"A_{uid}"
		B = f"B_{uid}"
		C = f"C_{uid}"
		self._created_merge_uuids.extend([A, B])

		frappe.get_doc({"doctype": "Customer Merge Log", "old_customer_uuid": A, "new_customer_uuid": B}).insert(
			ignore_permissions=True
		)
		frappe.get_doc({"doctype": "Customer Merge Log", "old_customer_uuid": B, "new_customer_uuid": C}).insert(
			ignore_permissions=True
		)

		original_get_value = frappe.db.get_value

		def mock_get_value(doctype, filters, fieldname=None):
			if doctype == "Customer":
				if filters == "C":
					return C
				if filters == "A":
					return A
			if doctype == "Customer Merge Log":
				if filters.get("old_customer_uuid") == C:
					return A
				if filters.get("old_customer_uuid") == A:
					return B
				if filters.get("old_customer_uuid") == B:
					return C
			return None

		frappe.db.get_value = mock_get_value
		try:
			with self.assertRaises(frappe.exceptions.ValidationError):
				customer_before_rename(None, None, "C", "A", merge=True)
		finally:
			frappe.db.get_value = original_get_value

	def test_05_pos_closing_dependency(self):
		inv = enqueue_event("POS Invoice", {"name": f"POS-{uuid.uuid4().hex[:8]}"})
		self._created_event_ids.append(inv)
		frappe.db.sql("UPDATE `tabBranch Sync Outbox` SET status='PERMANENT_FAILED' WHERE name=%s", (inv,))

		closing = enqueue_event("POS Closing", {"name": f"CLOSING-{uuid.uuid4().hex[:8]}"}, depends_on=[inv])
		self._created_event_ids.append(closing)
		frappe.db.commit()

		with patch("jk_sync.sync.outbox.is_outbox_v2_enabled", return_value=False):
			process_outbox()

		status = frappe.db.get_value("Branch Sync Outbox", closing, "status")
		self.assertEqual(status, "PERMANENT_FAILED")

