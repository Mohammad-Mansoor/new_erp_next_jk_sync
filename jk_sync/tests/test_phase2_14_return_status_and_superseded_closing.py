"""Phase 2.14 — Production Regression Tests for Return POS Invoice Status Drift & Superseded POS Closing.

Covers both root causes observed in live production telemetry:
1. ERPNext v15.123+ ``POSInvoice.on_submit() -> update_status_of_return_against()`` racing with
   Stage 3 consolidation and overwriting ``return_against.status`` from ``Consolidated`` back to
   ``Credit Note Issued`` (prevented in Stage 2 AND self-healed safely in Stage 3).
2. Cancelled-and-reclosed Branch ``POS Closing Entry`` events triggering ``OPENING_ALREADY_CLOSED``
   on Cloud (branch attaches ``superseded_closing_entries``; Cloud atomically cancels zero-merge-log
   superseded closings while preserving conflict protection for non-superseded duplicates or
   merge-log-linked closings).
"""

from __future__ import annotations

import json
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import frappe

from jk_sync.sync import events as events_mod
from jk_sync.sync import stage2_processor as s2_mod
from jk_sync.sync import stage3_processor as s3_mod
from jk_sync.sync.consolidation import ConsolidationResult


class _FakeFlags:
	def __init__(self) -> None:
		self.ignore_permissions = False


class _FakePOSInvoiceDoc:
	"""Minimal ERPNext v15.123+ POS Invoice stand-in exposing update_status_of_return_against()."""

	def __init__(self, data: dict) -> None:
		self._data = dict(data)
		self.name = data["name"]
		self.docstatus = data.get("docstatus", 0)
		self.owner = data.get("owner", "cashier@example.com")
		self.is_return = data.get("is_return", 0)
		self.return_against = data.get("return_against")
		self.flags = _FakeFlags()
		self.inserted = False
		self.submitted = False
		self.return_against_status_touched = False

	def get(self, key: str, default=None):
		return self._data.get(key, getattr(self, key, default))

	def as_dict(self) -> dict:
		return dict(self._data)

	def insert(self, **kwargs):
		self.inserted = True
		return self

	def submit(self):
		self.submitted = True
		self.docstatus = 1
		# ERPNext v15.123+ POSInvoice.on_submit() invokes update_status_of_return_against()
		self.update_status_of_return_against()
		return self

	def update_status_of_return_against(self):
		if self.is_return and self.return_against:
			self.return_against_status_touched = True


class _FakeClosingDoc:
	def __init__(self, data: dict) -> None:
		self._data = dict(data)
		self.name = data["name"]
		self.docstatus = data.get("docstatus", 0)
		self.pos_opening_entry = data.get("pos_opening_entry")
		self.company = data.get("company")
		self.pos_profile = data.get("pos_profile")
		self.user = data.get("user")
		self.owner = data.get("owner")
		self.flags = _FakeFlags()
		self.inserted = False
		self.submitted = False
		self.cancelled = False

	def get(self, key: str, default=None):
		return self._data.get(key, getattr(self, key, default))

	def as_dict(self) -> dict:
		return dict(self._data)

	def insert(self, **kwargs):
		self.inserted = True
		return self

	def submit(self):
		self.submitted = True
		self.docstatus = 1
		return self

	def cancel(self):
		self.cancelled = True
		self.docstatus = 2
		return self


class _FakeOpeningDoc:
	def __init__(self, name: str, pos_closing_entry: str | None) -> None:
		self.name = name
		self.docstatus = 1
		self.pos_closing_entry = pos_closing_entry
		self.status = "Closed" if pos_closing_entry else "Open"
		self.flags = _FakeFlags()
		self.saved = False

	def get(self, key: str, default=None):
		return getattr(self, key, default)

	def set_status(self):
		self.status = "Closed" if self.pos_closing_entry else "Open"

	def save(self):
		self.saved = True
		return self


class TestPhase214ReturnStatusAndSupersededClosing(unittest.TestCase):
	# ------------------------------------------------------------------
	# Bug 1: Stage 2 suppression of update_status_of_return_against()
	# ------------------------------------------------------------------

	def test_01_stage2_suppresses_update_status_of_return_against_on_new_return_invoice(self) -> None:
		parsed = s2_mod._ParsedDocPayload(
			event_type="POS Invoice",
			doctype="POS Invoice",
			docname="BR-001-ACC-PSINV-2026-00002",
			branch_id="BR-001",
			owner_user="cashier@example.com",
			doc_dict={
				"doctype": "POS Invoice",
				"name": "BR-001-ACC-PSINV-2026-00002",
				"company": "Jahan Kodak",
				"pos_profile": "BR-001 POS",
				"customer": "Walk-In",
				"is_return": 1,
				"return_against": "BR-001-ACC-PSINV-2026-00001",
			},
		)
		fake_doc = _FakePOSInvoiceDoc(parsed.doc_dict)

		with (
			patch.object(s2_mod, "resolve_canonical_customer"),
			patch.object(s2_mod, "_resolve_renamed_items_in_tx"),
			patch.object(s2_mod, "_validate_pos_profile_and_warehouse"),
			patch.object(s2_mod, "_check_pos_invoice_prerequisites_in_tx", return_value=False),
			patch.object(s2_mod, "_prepare_doc_dict_for_insert", return_value=(parsed.doc_dict, True)),
			patch.object(s2_mod, "validate_pos_single_warehouse", return_value="WH-BR001"),
			patch.object(s2_mod, "_compute_stage3_group_key", return_value="S3::WH::WH-BR001"),
			patch.object(s2_mod, "_stamp_owner_in_tx"),
			patch.object(frappe, "db", SimpleNamespace(exists=lambda *a, **k: False)),
			patch.object(frappe, "get_doc", return_value=fake_doc),
		):
			outcome = s2_mod._process_pos_invoice_in_tx(parsed)

		self.assertEqual(outcome.target_inbox_status, "STAGE2_DONE")
		self.assertTrue(fake_doc.inserted)
		self.assertTrue(fake_doc.submitted)
		self.assertFalse(
			fake_doc.return_against_status_touched,
			"Stage 2 MUST suppress ERPNext v15.123+ update_status_of_return_against() on return submit",
		)

	def test_02_stage2_suppresses_update_status_of_return_against_on_existing_draft_return(self) -> None:
		parsed = s2_mod._ParsedDocPayload(
			event_type="POS Invoice",
			doctype="POS Invoice",
			docname="BR-001-ACC-PSINV-2026-00002",
			branch_id="BR-001",
			owner_user="cashier@example.com",
			doc_dict={
				"doctype": "POS Invoice",
				"name": "BR-001-ACC-PSINV-2026-00002",
				"company": "Jahan Kodak",
				"pos_profile": "BR-001 POS",
				"customer": "Walk-In",
				"docstatus": 0,
				"is_return": 1,
				"return_against": "BR-001-ACC-PSINV-2026-00001",
			},
		)
		existing_draft = _FakePOSInvoiceDoc(parsed.doc_dict)

		with (
			patch.object(s2_mod, "resolve_canonical_customer"),
			patch.object(s2_mod, "_resolve_renamed_items_in_tx"),
			patch.object(s2_mod, "_validate_pos_profile_and_warehouse"),
			patch.object(s2_mod, "_verify_existing_document_consistency"),
			patch.object(s2_mod, "_check_pos_invoice_prerequisites_in_tx", return_value=False),
			patch.object(s2_mod, "validate_pos_single_warehouse", return_value="WH-BR001"),
			patch.object(s2_mod, "_compute_stage3_group_key", return_value="S3::WH::WH-BR001"),
			patch.object(s2_mod, "_stamp_owner_in_tx"),
			patch.object(frappe, "db", SimpleNamespace(exists=lambda *a, **k: True)),
			patch.object(frappe, "get_doc", return_value=existing_draft),
		):
			outcome = s2_mod._process_pos_invoice_in_tx(parsed)

		self.assertEqual(outcome.reconciliation_mode, "SUBMITTED_EXISTING_DRAFT")
		self.assertTrue(existing_draft.submitted)
		self.assertFalse(existing_draft.return_against_status_touched)

	def test_03_stage2_non_return_invoice_submits_normally(self) -> None:
		parsed = s2_mod._ParsedDocPayload(
			event_type="POS Invoice",
			doctype="POS Invoice",
			docname="BR-001-ACC-PSINV-2026-00001",
			branch_id="BR-001",
			owner_user="cashier@example.com",
			doc_dict={
				"doctype": "POS Invoice",
				"name": "BR-001-ACC-PSINV-2026-00001",
				"company": "Jahan Kodak",
				"pos_profile": "BR-001 POS",
				"customer": "Walk-In",
				"is_return": 0,
			},
		)
		fake_doc = _FakePOSInvoiceDoc(parsed.doc_dict)

		with (
			patch.object(s2_mod, "resolve_canonical_customer"),
			patch.object(s2_mod, "_resolve_renamed_items_in_tx"),
			patch.object(s2_mod, "_validate_pos_profile_and_warehouse"),
			patch.object(s2_mod, "_check_pos_invoice_prerequisites_in_tx", return_value=False),
			patch.object(s2_mod, "_prepare_doc_dict_for_insert", return_value=(parsed.doc_dict, True)),
			patch.object(s2_mod, "validate_pos_single_warehouse", return_value="WH-BR001"),
			patch.object(s2_mod, "_compute_stage3_group_key", return_value="S3::WH::WH-BR001"),
			patch.object(s2_mod, "_stamp_owner_in_tx"),
			patch.object(frappe, "db", SimpleNamespace(exists=lambda *a, **k: False)),
			patch.object(frappe, "get_doc", return_value=fake_doc),
		):
			outcome = s2_mod._process_pos_invoice_in_tx(parsed)

		self.assertEqual(outcome.target_inbox_status, "STAGE2_DONE")
		self.assertTrue(fake_doc.submitted)
		self.assertFalse(fake_doc.return_against_status_touched)

	# ------------------------------------------------------------------
	# Bug 1: Stage 3 self-healing of drifted POS Invoice status
	# ------------------------------------------------------------------

	def test_04_stage3_self_heals_drifted_original_invoice_status_before_return_consolidation(self) -> None:
		calls: list[tuple] = []
		fake_db = MagicMock()
		fake_db.sql.return_value = [
			{
				"name": "BR-001-ACC-PSINV-2026-00002",
				"docstatus": 1,
				"status": "Return",
				"company": "Jahan Kodak",
				"customer": "Walk-In",
				"posting_date": "2026-12-11",
				"posting_time": "16:56:00",
				"is_return": 1,
				"return_against": "BR-001-ACC-PSINV-2026-00001",
				"consolidated_invoice": None,
				"owner": "cashier@example.com",
			}
		]

		def _fake_get_value(dt, dn, fieldname, as_dict=False):
			if dt == "POS Invoice" and dn == "BR-001-ACC-PSINV-2026-00001":
				return {
					"name": "BR-001-ACC-PSINV-2026-00001",
					"docstatus": 1,
					"status": "Credit Note Issued",  # Drifted status from production!
					"consolidated_invoice": "ACC-SINV-2026-00008",
				}
			if dt == "Sales Invoice" and dn == "ACC-SINV-2026-00008" and fieldname == "docstatus":
				return 1
			return None

		fake_db.get_value.side_effect = _fake_get_value
		fake_db.set_value.side_effect = lambda *a, **k: calls.append(("set_value", a, k))

		def _fake_consolidate(*a, **k):
			calls.append(("consolidate", a, k))
			return ConsolidationResult(
				pos_invoice="BR-001-ACC-PSINV-2026-00002",
				consolidated_invoice="ACC-SINV-2026-00099",
				merge_log="POS-ML-00099",
				already_consolidated=False,
				posting_date="2026-12-11",
				posting_time="16:56:00",
			)

		inbox_row = {
			"event_id": "140b693efed7737d1579",
			"source_doctype": "POS Invoice",
			"source_docname": "BR-001-ACC-PSINV-2026-00002",
			"owner_user": "cashier@example.com",
			"warehouses_verified": 1,
			"stage3_group_key": "S3::WH::WH-BR001",
			"merge_log_posting_date": "2026-12-11",
			"merge_log_posting_time": "16:56:00",
		}

		with (
			patch.object(frappe, "db", fake_db),
			patch.object(frappe, "clear_document_cache") as mock_clear_cache,
			patch.object(s3_mod, "_find_sales_invoice_references_for_pos_invoice", return_value=[]),
			patch.object(s3_mod, "_stage3_erpnext_sync_context"),
			patch.object(s3_mod, "consolidate_single_pos_invoice_in_tx", side_effect=_fake_consolidate),
		):
			pos_name, res, mode = s3_mod._validate_and_consolidate_pos_invoice_in_tx(
				inbox_row, "S3::WH::WH-BR001"
			)

		self.assertEqual(pos_name, "BR-001-ACC-PSINV-2026-00002")
		self.assertEqual(res.consolidated_invoice, "ACC-SINV-2026-00099")
		self.assertEqual(mode, "CONSOLIDATED")
		# Self-heal MUST execute BEFORE consolidate_single_pos_invoice_in_tx
		self.assertEqual(calls[0][0], "set_value")
		self.assertEqual(calls[0][1], ("POS Invoice", "BR-001-ACC-PSINV-2026-00001", "status", "Consolidated"))
		self.assertEqual(calls[0][2], {"update_modified": False})
		self.assertEqual(calls[1][0], "consolidate")
		mock_clear_cache.assert_called_with("POS Invoice", "BR-001-ACC-PSINV-2026-00001")

	def test_05_stage3_rejects_drifted_status_if_original_si_not_submitted(self) -> None:
		fake_db = MagicMock()
		fake_db.sql.return_value = [
			{
				"name": "BR-001-ACC-PSINV-2026-00002",
				"docstatus": 1,
				"status": "Return",
				"is_return": 1,
				"return_against": "BR-001-ACC-PSINV-2026-00001",
				"consolidated_invoice": None,
			}
		]

		def _fake_get_value(dt, dn, fieldname, as_dict=False):
			if dt == "POS Invoice" and dn == "BR-001-ACC-PSINV-2026-00001":
				return {
					"name": "BR-001-ACC-PSINV-2026-00001",
					"docstatus": 1,
					"status": "Credit Note Issued",
					"consolidated_invoice": "ACC-SINV-2026-CANCELLED",
				}
			if dt == "Sales Invoice" and dn == "ACC-SINV-2026-CANCELLED":
				return 2  # Cancelled SI -> genuine inconsistency, must NOT heal
			return None

		fake_db.get_value.side_effect = _fake_get_value
		inbox_row = {
			"event_id": "140b693efed7737d1579",
			"source_doctype": "POS Invoice",
			"source_docname": "BR-001-ACC-PSINV-2026-00002",
			"warehouses_verified": 1,
			"stage3_group_key": "S3::WH::WH-BR001",
		}

		with (
			patch.object(frappe, "db", fake_db),
			patch.object(s3_mod, "_find_sales_invoice_references_for_pos_invoice", return_value=[]),
		):
			with self.assertRaises(s3_mod.Stage3PermanentError) as ctx:
				s3_mod._validate_and_consolidate_pos_invoice_in_tx(inbox_row, "S3::WH::WH-BR001")

		self.assertEqual(ctx.exception.error_code, "CONSOLIDATION_INCONSISTENT")
		fake_db.set_value.assert_not_called()

	def test_06_stage3_normal_consolidated_original_skips_redundant_write(self) -> None:
		fake_db = MagicMock()
		fake_db.sql.return_value = [
			{
				"name": "BR-001-ACC-PSINV-2026-00002",
				"docstatus": 1,
				"status": "Return",
				"is_return": 1,
				"return_against": "BR-001-ACC-PSINV-2026-00001",
				"consolidated_invoice": None,
			}
		]
		fake_db.get_value.return_value = {
			"name": "BR-001-ACC-PSINV-2026-00001",
			"docstatus": 1,
			"status": "Consolidated",
			"consolidated_invoice": "ACC-SINV-2026-00008",
		}
		inbox_row = {
			"event_id": "140b693efed7737d1579",
			"source_doctype": "POS Invoice",
			"source_docname": "BR-001-ACC-PSINV-2026-00002",
			"warehouses_verified": 1,
			"stage3_group_key": "S3::WH::WH-BR001",
		}

		with (
			patch.object(frappe, "db", fake_db),
			patch.object(s3_mod, "_find_sales_invoice_references_for_pos_invoice", return_value=[]),
			patch.object(s3_mod, "_stage3_erpnext_sync_context"),
			patch.object(
				s3_mod,
				"consolidate_single_pos_invoice_in_tx",
				return_value=ConsolidationResult(
					pos_invoice="BR-001-ACC-PSINV-2026-00002",
					consolidated_invoice="ACC-SINV-2026-00099",
					merge_log="POS-ML-00099",
					already_consolidated=False,
					posting_date="2026-12-11",
					posting_time="16:56:00",
				),
			),
		):
			_, res, _ = s3_mod._validate_and_consolidate_pos_invoice_in_tx(inbox_row, "S3::WH::WH-BR001")

		self.assertEqual(res.consolidated_invoice, "ACC-SINV-2026-00099")
		fake_db.set_value.assert_not_called()

	def test_07_stage3_case_bc_reconciliation_heals_own_drifted_status(self) -> None:
		fake_db = MagicMock()
		fake_db.sql.return_value = [
			{
				"name": "BR-001-ACC-PSINV-2026-00001",
				"docstatus": 1,
				"status": "Credit Note Issued",
				"is_return": 0,
				"return_against": None,
				"consolidated_invoice": "ACC-SINV-2026-00008",
				"posting_date": "2026-12-11",
				"posting_time": "16:55:00",
			}
		]
		fake_db.get_value.return_value = 1  # Sales Invoice docstatus == 1
		inbox_row = {
			"event_id": "c844b6ed67595a264e81",
			"source_doctype": "POS Invoice",
			"source_docname": "BR-001-ACC-PSINV-2026-00001",
			"warehouses_verified": 1,
			"stage3_group_key": "S3::WH::WH-BR001",
		}

		with (
			patch.object(frappe, "db", fake_db),
			patch.object(frappe, "clear_document_cache") as mock_clear_cache,
			patch.object(s3_mod, "_find_sales_invoice_references_for_pos_invoice", return_value=[]),
			patch.object(s3_mod, "_find_submitted_merge_log_for_pos_invoice", return_value="POS-ML-00008"),
		):
			_, res, mode = s3_mod._validate_and_consolidate_pos_invoice_in_tx(inbox_row, "S3::WH::WH-BR001")

		self.assertEqual(mode, "ALREADY_CONSOLIDATED")
		self.assertEqual(res.consolidated_invoice, "ACC-SINV-2026-00008")
		fake_db.set_value.assert_called_once_with(
			"POS Invoice",
			"BR-001-ACC-PSINV-2026-00001",
			"status",
			"Consolidated",
			update_modified=False,
		)
		mock_clear_cache.assert_called_with("POS Invoice", "BR-001-ACC-PSINV-2026-00001")

	# ------------------------------------------------------------------
	# Bug 2: Superseded POS Closing Entry handling (Branch + Cloud Stage 2)
	# ------------------------------------------------------------------

	def test_08_on_pos_closing_submit_attaches_superseded_closing_entries(self) -> None:
		closing_doc = _FakeClosingDoc(
			{
				"name": "BR-001-POS-CLO-2026-00021",
				"pos_opening_entry": "BR-001-POS-OPE-2026-00017",
				"amended_from": "BR-001-POS-CLO-2026-00019",
			}
		)
		with (
			patch.object(frappe, "flags", SimpleNamespace(is_syncing=False)),
			patch.object(events_mod, "is_branch_server", return_value=True),
			patch.object(events_mod, "enqueue_event") as mock_enqueue,
			patch.object(
				frappe,
				"get_all",
				return_value=["BR-001-POS-CLO-2026-00020"],
			),
		):
			events_mod.on_pos_closing_submit(closing_doc, "on_submit")

		mock_enqueue.assert_called_once()
		event_type, payload = mock_enqueue.call_args[0][0], mock_enqueue.call_args[0][1]
		self.assertEqual(event_type, "POS Closing")
		self.assertEqual(
			payload["superseded_closing_entries"],
			["BR-001-POS-CLO-2026-00020", "BR-001-POS-CLO-2026-00019"],
		)

	def test_09_parse_payload_extracts_superseded_and_amended_from_for_pos_closing(self) -> None:
		fake_db = MagicMock()
		fake_db.get_value.return_value = {
			"name": "cashier@example.com",
			"branch_id": "BR-001",
			"enabled": 1,
		}
		inbox_row = {
			"event_type": "POS Closing",
			"branch_id": "BR-001",
			"owner_user": "cashier@example.com",
			"source_doctype": "POS Closing Entry",
			"source_docname": "BR-001-POS-CLO-2026-00021",
			"payload": json.dumps(
				{
					"doc": {
						"doctype": "POS Closing Entry",
						"name": "BR-001-POS-CLO-2026-00021",
						"amended_from": "BR-001-POS-CLO-2026-00020",
					},
					"superseded_closing_entries": [
						"BR-001-POS-CLO-2026-00019",
						"BR-001-POS-CLO-2026-00020",
						"BR-001-POS-CLO-2026-00021",  # self must be excluded
					],
				}
			),
		}
		with patch.object(frappe, "db", fake_db):
			parsed = s2_mod._validate_and_parse_event_payload(inbox_row)

		self.assertEqual(
			parsed.superseded_closing_entries,
			("BR-001-POS-CLO-2026-00019", "BR-001-POS-CLO-2026-00020"),
		)

	def test_10_unsuperseded_duplicate_closing_still_raises_opening_already_closed(self) -> None:
		fake_db = MagicMock()
		fake_db.get_value.return_value = {
			"name": "BR-001-POS-OPE-2026-00017",
			"docstatus": 1,
			"status": "Closed",
			"pos_closing_entry": "BR-001-POS-CLO-2026-00020",
		}
		fake_db.sql.return_value = [("BR-001-POS-CLO-2026-00020",)]

		doc_dict = {
			"company": "Jahan Kodak",
			"pos_profile": "BR-001 POS",
			"user": "cashier@example.com",
			"pos_opening_entry": "BR-001-POS-OPE-2026-00017",
			"pos_transactions": [],
		}
		with (
			patch.object(frappe, "db", fake_db),
			patch.object(s2_mod, "_validate_pos_profile_and_warehouse"),
		):
			with self.assertRaises(s2_mod.Stage2DocumentConflictError) as ctx:
				s2_mod._check_pos_closing_prerequisites_in_tx(
					doc_dict,
					"BR-001-POS-CLO-2026-00021",
					superseded_closing_entries=(),
				)

		self.assertEqual(ctx.exception.error_code, "OPENING_ALREADY_CLOSED")
		self.assertIn("BR-001-POS-CLO-2026-00020", str(ctx.exception))

	def test_11_superseded_closing_defers_if_invoice_unconsolidated_without_cancelling(self) -> None:
		fake_db = MagicMock()

		def _fake_get_value(dt, dn, fields, as_dict=False):
			if dt == "POS Opening Entry":
				return {
					"name": "BR-001-POS-OPE-2026-00017",
					"docstatus": 1,
					"status": "Closed",
					"pos_closing_entry": "BR-001-POS-CLO-2026-00020",
				}
			if dt == "POS Invoice":
				return {
					"name": "BR-001-ACC-PSINV-2026-00099",
					"docstatus": 1,
					"consolidated_invoice": "",  # Still waiting on Stage 3!
				}
			return None

		fake_db.get_value.side_effect = _fake_get_value
		fake_db.sql.return_value = [("BR-001-POS-CLO-2026-00020",)]

		parsed = s2_mod._ParsedDocPayload(
			event_type="POS Closing",
			doctype="POS Closing Entry",
			docname="BR-001-POS-CLO-2026-00021",
			branch_id="BR-001",
			owner_user="cashier@example.com",
			doc_dict={
				"doctype": "POS Closing Entry",
				"name": "BR-001-POS-CLO-2026-00021",
				"company": "Jahan Kodak",
				"pos_profile": "BR-001 POS",
				"user": "cashier@example.com",
				"pos_opening_entry": "BR-001-POS-OPE-2026-00017",
				"pos_transactions": [{"pos_invoice": "BR-001-ACC-PSINV-2026-00099"}],
			},
			superseded_closing_entries=("BR-001-POS-CLO-2026-00020",),
		)
		fake_db.exists.return_value = False

		with (
			patch.object(frappe, "db", fake_db),
			patch.object(s2_mod, "_validate_pos_profile_and_warehouse"),
			patch.object(s2_mod, "_cancel_superseded_pos_closings_in_tx") as mock_cancel,
		):
			with self.assertRaises(s2_mod.Stage2RetryableDependencyError):
				s2_mod._process_pos_closing_in_tx(parsed)

		mock_cancel.assert_not_called()

	def test_12_superseded_closing_cancels_zero_merge_log_prior_and_submits_replacement(self) -> None:
		prev_closing = _FakeClosingDoc(
			{
				"name": "BR-001-POS-CLO-2026-00020",
				"docstatus": 1,
				"pos_opening_entry": "BR-001-POS-OPE-2026-00017",
				"company": "Jahan Kodak",
				"pos_profile": "BR-001 POS",
				"user": "cashier@example.com",
			}
		)
		new_closing = _FakeClosingDoc(
			{
				"doctype": "POS Closing Entry",
				"name": "BR-001-POS-CLO-2026-00021",
				"docstatus": 0,
				"pos_opening_entry": "BR-001-POS-OPE-2026-00017",
				"company": "Jahan Kodak",
				"pos_profile": "BR-001 POS",
				"user": "cashier@example.com",
				"pos_transactions": [{"pos_invoice": "BR-001-ACC-PSINV-2026-00001"}],
			}
		)
		opening_doc = _FakeOpeningDoc("BR-001-POS-OPE-2026-00017", "BR-001-POS-CLO-2026-00020")

		# Simulate CustomPOSClosingEntry.on_cancel() clearing opening pointer
		orig_cancel = prev_closing.cancel

		def _cancel_and_reopen():
			orig_cancel()
			opening_doc.pos_closing_entry = None
			opening_doc.set_status()
			return prev_closing

		prev_closing.cancel = _cancel_and_reopen

		fake_db = MagicMock()
		fake_db.exists.side_effect = lambda dt, dn: (dt == "POS Closing Entry" and dn == "BR-001-POS-CLO-2026-00020")

		def _fake_get_value(dt, dn, fields, as_dict=False):
			if dt == "POS Opening Entry":
				return {
					"name": "BR-001-POS-OPE-2026-00017",
					"docstatus": 1,
					"status": "Closed",
					"pos_closing_entry": "BR-001-POS-CLO-2026-00020",
				}
			if dt == "POS Invoice":
				return {
					"name": "BR-001-ACC-PSINV-2026-00001",
					"docstatus": 1,
					"consolidated_invoice": "ACC-SINV-2026-00008",
				}
			return None

		fake_db.get_value.side_effect = _fake_get_value

		def _fake_sql(query, params=None, **kwargs):
			if "tabPOS Closing Entry" in query:
				return [("BR-001-POS-CLO-2026-00020",)]
			if "tabPOS Invoice Merge Log" in query:
				return []  # Zero linked submitted Merge Logs -> safe to cancel!
			return []

		fake_db.sql.side_effect = _fake_sql

		def _fake_get_doc(arg1, arg2=None, **kwargs):
			if isinstance(arg1, dict):
				return new_closing
			if arg1 == "POS Closing Entry" and arg2 == "BR-001-POS-CLO-2026-00020":
				return prev_closing
			if arg1 == "POS Opening Entry" and arg2 == "BR-001-POS-OPE-2026-00017":
				return opening_doc
			raise AssertionError(f"Unexpected get_doc({arg1!r}, {arg2!r})")

		parsed = s2_mod._ParsedDocPayload(
			event_type="POS Closing",
			doctype="POS Closing Entry",
			docname="BR-001-POS-CLO-2026-00021",
			branch_id="BR-001",
			owner_user="cashier@example.com",
			doc_dict=new_closing.as_dict(),
			superseded_closing_entries=("BR-001-POS-CLO-2026-00020",),
		)

		with (
			patch.object(frappe, "db", fake_db),
			patch.object(frappe, "get_doc", side_effect=_fake_get_doc),
			patch.object(frappe, "clear_document_cache"),
			patch.object(s2_mod, "_validate_pos_profile_and_warehouse"),
			patch.object(s2_mod, "_prepare_doc_dict_for_insert", return_value=(new_closing.as_dict(), True)),
			patch.object(s2_mod, "_stamp_owner_in_tx"),
		):
			outcome = s2_mod._process_pos_closing_in_tx(parsed)

		self.assertEqual(outcome.target_inbox_status, "PROCESSED")
		self.assertEqual(outcome.docname, "BR-001-POS-CLO-2026-00021")
		self.assertTrue(prev_closing.cancelled)
		self.assertEqual(prev_closing.docstatus, 2)
		self.assertTrue(new_closing.inserted)
		self.assertTrue(new_closing.submitted)

	def test_13_superseded_closing_refuses_cancel_when_submitted_merge_log_exists(self) -> None:
		prev_closing = _FakeClosingDoc(
			{
				"name": "BR-001-POS-CLO-2026-00020",
				"docstatus": 1,
				"pos_opening_entry": "BR-001-POS-OPE-2026-00017",
				"company": "Jahan Kodak",
				"pos_profile": "BR-001 POS",
			}
		)
		fake_db = MagicMock()
		fake_db.exists.return_value = True
		fake_db.sql.return_value = [("POS-ML-2026-00001",)]  # Linked submitted Merge Log!

		with (
			patch.object(frappe, "db", fake_db),
			patch.object(frappe, "get_doc", return_value=prev_closing),
		):
			with self.assertRaises(s2_mod.Stage2DocumentConflictError) as ctx:
				s2_mod._cancel_superseded_pos_closings_in_tx(
					["BR-001-POS-CLO-2026-00020"],
					opening_ref="BR-001-POS-OPE-2026-00017",
					company="Jahan Kodak",
					pos_profile="BR-001 POS",
				)

		self.assertEqual(ctx.exception.error_code, "OPENING_ALREADY_CLOSED")
		self.assertIn("POS-ML-2026-00001", str(ctx.exception))
		self.assertFalse(prev_closing.cancelled)

	def test_14_superseded_closing_clears_stale_opening_pointer_when_already_cancelled(self) -> None:
		prev_closing = _FakeClosingDoc(
			{
				"name": "BR-001-POS-CLO-2026-00020",
				"docstatus": 2,  # Already cancelled on Cloud
				"pos_opening_entry": "BR-001-POS-OPE-2026-00017",
				"company": "Jahan Kodak",
				"pos_profile": "BR-001 POS",
			}
		)
		opening_doc = _FakeOpeningDoc("BR-001-POS-OPE-2026-00017", "BR-001-POS-CLO-2026-00020")
		fake_db = MagicMock()
		fake_db.exists.return_value = True

		def _fake_get_doc(dt, dn, **kwargs):
			if dt == "POS Closing Entry":
				return prev_closing
			if dt == "POS Opening Entry":
				return opening_doc
			raise AssertionError(dt)

		with (
			patch.object(frappe, "db", fake_db),
			patch.object(frappe, "get_doc", side_effect=_fake_get_doc),
			patch.object(frappe, "clear_document_cache"),
		):
			s2_mod._cancel_superseded_pos_closings_in_tx(
				["BR-001-POS-CLO-2026-00020"],
				opening_ref="BR-001-POS-OPE-2026-00017",
				company="Jahan Kodak",
				pos_profile="BR-001 POS",
			)

		self.assertIsNone(opening_doc.pos_closing_entry)
		self.assertEqual(opening_doc.status, "Open")
		self.assertTrue(opening_doc.saved)


if __name__ == "__main__":
	unittest.main()
