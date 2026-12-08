"""Phase 2.1 — Stage 1 Cloud Batch Ingestion (`receive_sync_batch`).

Responsibilities:
- Authenticate originating branch via HMAC-SHA256 (`X-Branch-ID`, `X-Timestamp`, `X-Signature`)
  against ``Cloud Branch Master`` (over exact raw HTTP bytes, prior to gzip decompression or JSON
  parsing) and enforce Cloud server role (`Branch Sync Config.is_cloud == 1`).
- Validate batch envelope, single-branch ownership, per-event identity (`event_id`, `branch_id`,
  `branch_seq_id`), event metadata, user authorization (`User.branch_id`), and payload structure.
- Persist accepted events durably into ``tabBranch Sync Inbox`` (status ``RECEIVED``) and any
  explicit/derived dependency edges into ``jk_sync_dependency`` inside a single
  ``strict_sync_transaction`` following the monotonic global lock hierarchy (``L3 -> L7 -> L8``).
- Handle duplicates and unique-constraint races idempotently using per-event ``SAVEPOINT``s and
  locking current reads (``LOCK IN SHARE MODE``) so MariaDB ``REPEATABLE READ`` snapshots can
  never miss a concurrently committed duplicate.
- Never execute ERPNext business document creation, submission, stock updates, GL postings, or
  consolidation inside the HTTP request.
- Never assume that a larger ``branch_seq_id`` implies all smaller sequence numbers have already
  committed.
- Return a structured acknowledgment only after ``tx_ctx.committed`` is True.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import random
import time
import zlib
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

import frappe
import pymysql
from frappe.utils import cint, get_datetime, get_time, getdate

from jk_sync.db.schema import EPOCH_TIMESTAMP
from jk_sync.db.tx import strict_sync_transaction

MAX_BATCH_SIZE = 250
MAX_BATCH_PAYLOAD_BYTES = 16 * 1024 * 1024  # 16 MiB decompressed cap
MAX_IDENTIFIER_LEN = 140
MAX_BIGINT_SIGNED = (1 << 63) - 1

STAGE1_MAX_STATEMENT_TIME = 15
STAGE1_IDLE_TX_TIMEOUT = 30
MAX_DEADLOCK_RETRIES = 3

TRANSIENT_LOCK_ERRNOS = frozenset({1205, 1213})

EVENT_TYPE_TO_DEFAULT_DOCTYPE: dict[str, str] = {
	"POS Opening": "POS Opening Entry",
	"POS Invoice": "POS Invoice",
	"POS Exchange": "POS Exchange",
	"POS Closing": "POS Closing Entry",
	"Customer": "Customer",
	"Item": "Item",
}

EVENT_TYPE_TO_STAGE2_PRIORITY: dict[str, int] = {
	"Customer": 5,
	"Item": 5,
	"POS Opening": 10,
	"POS Invoice": 20,
	"POS Exchange": 30,
	"POS Closing": 40,
}

SUPPORTED_EVENT_TYPES = frozenset(EVENT_TYPE_TO_DEFAULT_DOCTYPE.keys())
VALID_REQUIRED_STAGES = frozenset({"STAGE2", "PROCESSED"})
VALID_APPLIES_TO_STAGES = frozenset({"STAGE2", "STAGE3"})


@dataclass(frozen=True)
class DependencySpec:
	depends_on_doctype: str
	depends_on_name: str
	required_stage: str
	applies_to_stage: str

	@property
	def doc_key(self) -> str:
		return f"{self.depends_on_doctype}::{self.depends_on_name}"


@dataclass(frozen=True)
class ParsedStage1Event:
	input_idx: int
	event_id: str
	branch_id: str
	branch_seq_id: int
	event_type: str
	owner_user: str
	source_doctype: str
	source_docname: str | None
	stage2_priority: int
	posting_datetime: datetime | None
	merge_log_posting_date: date | None
	merge_log_posting_time: str | None
	payload_json: str
	payload_hash: str
	dependencies: tuple[DependencySpec, ...] = field(default_factory=tuple)


def is_cloud_server() -> bool:
	"""Return True iff this site is configured as a Cloud server."""
	config = frappe.get_single("Branch Sync Config")
	return bool(cint(getattr(config, "is_cloud", 0)))


def compute_canonical_payload_json(payload_dict: dict[str, Any]) -> str:
	"""Serialize ``payload_dict`` deterministically for storage and SHA-256 hashing."""
	return json.dumps(payload_dict, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def compute_canonical_payload_hash(canonical_payload_json: str) -> str:
	"""Compute SHA-256 hex digest over canonical payload JSON."""
	return hashlib.sha256(canonical_payload_json.encode("utf-8")).hexdigest()


def compute_batch_signature(branch_id: str, timestamp_str: str, raw_body: bytes, api_secret: str) -> str:
	"""Compute HMAC-SHA256 hex signature over ``branch_id + timestamp + raw_body``."""
	canonical = f"{branch_id}{timestamp_str}".encode("utf-8") + raw_body
	return hmac.new(api_secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()


def _get_mysql_errno(exc: BaseException) -> int | None:
	if isinstance(exc, pymysql.MySQLError) and exc.args:
		first = exc.args[0]
		if isinstance(first, int):
			return first
	cause = exc.__cause__ or exc.__context__
	if cause is not None and cause is not exc:
		return _get_mysql_errno(cause)
	return None


def _is_duplicate_key_error(exc: BaseException) -> bool:
	if isinstance(exc, (frappe.exceptions.DuplicateEntryError, frappe.exceptions.UniqueValidationError)):
		return True
	errno = _get_mysql_errno(exc)
	if errno == 1062:
		return True
	msg = str(exc)
	return "1062" in msg or "Duplicate entry" in msg


def _is_transient_lock_error(exc: BaseException) -> bool:
	errno = _get_mysql_errno(exc)
	return errno in TRANSIENT_LOCK_ERRNOS


def _set_http_status(status_code: int) -> None:
	if getattr(frappe.local, "response", None) is not None:
		frappe.local.response["http_status_code"] = status_code


def _decode_request_body(raw_body: bytes, content_encoding: str | None) -> tuple[bytes | None, dict[str, Any] | None]:
	"""Decode plain or gzipped HTTP body with strict decompressed size bounds."""
	encoding = (content_encoding or "").strip().lower()
	if encoding == "gzip":
		try:
			decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
			decoded = decompressor.decompress(raw_body, MAX_BATCH_PAYLOAD_BYTES + 1)
			if len(decoded) > MAX_BATCH_PAYLOAD_BYTES or decompressor.unconsumed_tail:
				_set_http_status(413)
				return None, {
					"status": "REJECTED",
					"error_code": "PAYLOAD_TOO_LARGE",
					"message": f"Decompressed batch payload exceeds {MAX_BATCH_PAYLOAD_BYTES} bytes limit.",
				}
			decoded += decompressor.flush()
			if len(decoded) > MAX_BATCH_PAYLOAD_BYTES:
				_set_http_status(413)
				return None, {
					"status": "REJECTED",
					"error_code": "PAYLOAD_TOO_LARGE",
					"message": f"Decompressed batch payload exceeds {MAX_BATCH_PAYLOAD_BYTES} bytes limit.",
				}
			return decoded, None
		except Exception:
			_set_http_status(400)
			return None, {
				"status": "REJECTED",
				"error_code": "INVALID_GZIP",
				"message": "Invalid gzip-compressed request body.",
			}

	if encoding and encoding != "identity":
		_set_http_status(400)
		return None, {
			"status": "REJECTED",
			"error_code": "UNSUPPORTED_CONTENT_ENCODING",
			"message": f"Unsupported Content-Encoding: {encoding}",
		}

	if len(raw_body) > MAX_BATCH_PAYLOAD_BYTES:
		_set_http_status(413)
		return None, {
			"status": "REJECTED",
			"error_code": "PAYLOAD_TOO_LARGE",
			"message": f"Batch payload exceeds {MAX_BATCH_PAYLOAD_BYTES} bytes limit.",
		}

	return raw_body, None


def _authenticate_branch_request(
	headers: Any,
	raw_body: bytes,
) -> tuple[str | None, dict[str, Any] | None]:
	"""Validate Cloud server role, HMAC headers, branch registration, and signature."""
	if not is_cloud_server():
		_set_http_status(403)
		return None, {
			"status": "REJECTED",
			"error_code": "NOT_CLOUD_SERVER",
			"message": "receive_sync_batch is only enabled on servers configured with is_cloud=1.",
		}

	branch_id = (headers.get("X-Branch-ID") or "").strip()
	timestamp_str = (headers.get("X-Timestamp") or "").strip()
	signature = (headers.get("X-Signature") or "").strip()

	if not branch_id or not timestamp_str or not signature:
		_set_http_status(401)
		return None, {
			"status": "REJECTED",
			"error_code": "MISSING_AUTH_HEADERS",
			"message": "Missing required HMAC headers (X-Branch-ID, X-Timestamp, X-Signature).",
		}

	if len(branch_id) > MAX_IDENTIFIER_LEN:
		_set_http_status(401)
		return None, {
			"status": "REJECTED",
			"error_code": "INVALID_BRANCH_ID",
			"message": "Branch ID exceeds maximum allowed length.",
		}

	try:
		int(timestamp_str)
	except ValueError:
		_set_http_status(401)
		return None, {
			"status": "REJECTED",
			"error_code": "INVALID_TIMESTAMP",
			"message": "Invalid X-Timestamp header format.",
		}

	branch_meta = frappe.db.get_value(
		"Cloud Branch Master",
		branch_id,
		["name", "is_active"],
		as_dict=True,
	)
	try:
		secret = frappe.get_doc("Cloud Branch Master", branch_id).get_password("api_secret") if branch_meta else None
	except Exception:
		secret = None

	if not secret:
		_set_http_status(401)
		return None, {
			"status": "REJECTED",
			"error_code": "UNAUTHORIZED_BRANCH",
			"message": f"Branch ID '{branch_id}' not found or unauthorized.",
		}

	expected_sig = compute_batch_signature(branch_id, timestamp_str, raw_body, secret)
	if not hmac.compare_digest(expected_sig, signature):
		_set_http_status(401)
		return None, {
			"status": "REJECTED",
			"error_code": "INVALID_SIGNATURE",
			"message": "Invalid HMAC signature.",
		}

	if branch_meta and branch_meta.get("is_active") is not None and cint(branch_meta.get("is_active")) != 1:
		_set_http_status(403)
		return None, {
			"status": "REJECTED",
			"error_code": "BRANCH_DISABLED",
			"message": f"Branch ID '{branch_id}' is disabled on Cloud.",
		}

	return branch_id, None


def _reject_event(
	*,
	input_idx: int,
	event_id: str | None,
	branch_seq_id: Any,
	error_code: str,
	message: str,
) -> dict[str, Any]:
	return {
		"index": input_idx,
		"event_id": event_id,
		"branch_seq_id": branch_seq_id if isinstance(branch_seq_id, int) and not isinstance(branch_seq_id, bool) else None,
		"status": "REJECTED",
		"error_code": error_code,
		"message": message,
	}


def _extract_dependencies(
	raw_depends_on: Any,
	event_type: str,
	source_doctype: str,
	source_docname: str | None,
	doc_dict: dict[str, Any],
) -> tuple[tuple[DependencySpec, ...] | None, str | None]:
	"""Extract and validate explicit + implicit ERPNext dependency edges."""
	deps: dict[tuple[str, str, str, str], DependencySpec] = {}

	def _add_dep(dt: str, dn: str, req_stage: str, applies_stage: str) -> None:
		dt_clean = dt.strip()
		dn_clean = dn.strip()
		if not dt_clean or not dn_clean:
			return
		if source_docname and dt_clean == source_doctype and dn_clean == source_docname:
			return
		key = (dt_clean, dn_clean, req_stage, applies_stage)
		deps[key] = DependencySpec(
			depends_on_doctype=dt_clean,
			depends_on_name=dn_clean,
			required_stage=req_stage,
			applies_to_stage=applies_stage,
		)

	# 1. Explicit dependencies supplied by branch Outbox v2
	if raw_depends_on is not None:
		if not isinstance(raw_depends_on, list):
			return None, "'depends_on' must be a list of dependency objects."
		for dep in raw_depends_on:
			if not isinstance(dep, dict):
				return None, "Each entry in 'depends_on' must be a JSON object."
			dt = dep.get("doctype") or dep.get("depends_on_doctype")
			dn = dep.get("name") or dep.get("depends_on_name")
			req_stage = str(dep.get("required_stage") or "STAGE2").strip().upper()
			applies_stage = str(dep.get("applies_to_stage") or "STAGE2").strip().upper()
			if not isinstance(dt, str) or not dt.strip() or len(dt.strip()) > MAX_IDENTIFIER_LEN:
				return None, "Dependency 'doctype' must be a non-empty string (<= 140 chars)."
			if not isinstance(dn, str) or not dn.strip() or len(dn.strip()) > MAX_IDENTIFIER_LEN:
				return None, "Dependency 'name' must be a non-empty string (<= 140 chars)."
			if req_stage not in VALID_REQUIRED_STAGES:
				return None, f"Invalid dependency required_stage '{req_stage}'."
			if applies_stage not in VALID_APPLIES_TO_STAGES:
				return None, f"Invalid dependency applies_to_stage '{applies_stage}'."
			_add_dep(dt, dn, req_stage, applies_stage)

	# 2. Implicit ERPNext document-graph dependencies derived from payload['doc']
	if event_type == "POS Invoice":
		opening_ref = doc_dict.get("custom_pos_opening_entry")
		if isinstance(opening_ref, str) and opening_ref.strip():
			_add_dep("POS Opening Entry", opening_ref, "STAGE2", "STAGE2")

		if cint(doc_dict.get("is_return")) == 1:
			return_against = doc_dict.get("return_against")
			if isinstance(return_against, str) and return_against.strip():
				_add_dep("POS Invoice", return_against, "STAGE2", "STAGE2")
				_add_dep("POS Invoice", return_against, "PROCESSED", "STAGE3")

	elif event_type == "POS Exchange":
		for link_field in ("original_invoice", "return_invoice", "replacement_invoice"):
			inv_ref = doc_dict.get(link_field)
			if isinstance(inv_ref, str) and inv_ref.strip():
				_add_dep("POS Invoice", inv_ref, "STAGE2", "STAGE2")

	elif event_type == "POS Closing":
		opening_ref = doc_dict.get("pos_opening_entry")
		if isinstance(opening_ref, str) and opening_ref.strip():
			_add_dep("POS Opening Entry", opening_ref, "STAGE2", "STAGE2")

		pos_txns = doc_dict.get("pos_transactions")
		if isinstance(pos_txns, list):
			for row in pos_txns:
				if isinstance(row, dict):
					inv_ref = row.get("pos_invoice")
					if isinstance(inv_ref, str) and inv_ref.strip():
						_add_dep("POS Invoice", inv_ref, "PROCESSED", "STAGE2")

	ordered = tuple(deps[k] for k in sorted(deps.keys()))
	return ordered, None


def _parse_and_validate_event(
	raw_event: Any,
	*,
	input_idx: int,
	authenticated_branch_id: str,
	user_branch_map: dict[str, dict[str, Any]],
) -> tuple[ParsedStage1Event | None, dict[str, Any] | None]:
	"""Validate one event envelope and payload without mutating ERPNext tables."""
	if not isinstance(raw_event, dict):
		return None, _reject_event(
			input_idx=input_idx,
			event_id=None,
			branch_seq_id=None,
			error_code="INVALID_EVENT_FORMAT",
			message="Each event in 'events' must be a JSON object.",
		)

	raw_event_id = raw_event.get("event_id")
	event_id = raw_event_id.strip() if isinstance(raw_event_id, str) else ""
	raw_seq = raw_event.get("branch_seq_id")

	if not event_id or len(event_id) > MAX_IDENTIFIER_LEN:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id or None,
			branch_seq_id=raw_seq,
			error_code="INVALID_EVENT_ID",
			message="Field 'event_id' must be a non-empty string (<= 140 chars).",
		)

	# Single-branch ownership enforcement (mandatory non-empty event branch_id matching auth branch)
	ev_branch = raw_event.get("branch_id")
	if not isinstance(ev_branch, str) or not ev_branch.strip():
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=raw_seq,
			error_code="MISSING_BRANCH_ID",
			message="Field 'branch_id' must be a non-empty string matching the authenticated branch.",
		)
	if ev_branch.strip() != authenticated_branch_id:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=raw_seq,
			error_code="BRANCH_ID_MISMATCH",
			message=f"Event branch_id '{ev_branch}' does not match authenticated branch '{authenticated_branch_id}'.",
		)

	# Strict positive integer validation for branch_seq_id (no contiguity/high-water-mark assumptions)
	if (
		not isinstance(raw_seq, int)
		or isinstance(raw_seq, bool)
		or raw_seq <= 0
		or raw_seq > MAX_BIGINT_SIGNED
	):
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=raw_seq,
			error_code="INVALID_BRANCH_SEQ_ID",
			message="Field 'branch_seq_id' must be a strictly positive 64-bit integer.",
		)
	branch_seq_id = int(raw_seq)

	raw_event_type = raw_event.get("event_type")
	event_type = raw_event_type.strip() if isinstance(raw_event_type, str) else ""
	if event_type not in SUPPORTED_EVENT_TYPES:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="UNSUPPORTED_EVENT_TYPE",
			message=f"Unsupported or missing event_type: '{event_type}'.",
		)

	raw_owner = raw_event.get("owner") if raw_event.get("owner") is not None else raw_event.get("owner_user")
	owner_user = raw_owner.strip() if isinstance(raw_owner, str) else ""
	if not owner_user or len(owner_user) > MAX_IDENTIFIER_LEN:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_OWNER",
			message="Field 'owner' must be a non-empty user identifier (<= 140 chars).",
		)

	if owner_user == "Administrator":
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="UNAUTHORIZED_USER",
			message="User 'Administrator' is not permitted for branch sync events.",
		)

	user_info = user_branch_map.get(owner_user)
	if not user_info:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="UNAUTHORIZED_USER",
			message=f"User '{owner_user}' is not authorized for branch '{authenticated_branch_id}'.",
		)
	if cint(user_info.get("enabled")) != 1:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="USER_DISABLED",
			message=f"User '{owner_user}' is disabled.",
		)
	if user_info.get("branch_id") != authenticated_branch_id:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="UNAUTHORIZED_USER",
			message=f"User '{owner_user}' is not authorized for branch '{authenticated_branch_id}'.",
		)

	# Validate payload structure
	raw_payload = raw_event.get("payload")
	if isinstance(raw_payload, str):
		try:
			payload_dict = json.loads(raw_payload)
		except Exception:
			return None, _reject_event(
				input_idx=input_idx,
				event_id=event_id,
				branch_seq_id=branch_seq_id,
				error_code="INVALID_PAYLOAD",
				message="Field 'payload' is not valid JSON.",
			)
	elif isinstance(raw_payload, dict):
		payload_dict = raw_payload
	else:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_PAYLOAD",
			message="Field 'payload' must be a JSON object containing a 'doc' object.",
		)

	if not isinstance(payload_dict, dict):
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_PAYLOAD",
			message="Field 'payload' must decode to a JSON object.",
		)

	doc_dict = payload_dict.get("doc")
	if not isinstance(doc_dict, dict) or not doc_dict:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_PAYLOAD",
			message="Payload must contain a non-empty 'doc' object.",
		)

	expected_default_doctype = EVENT_TYPE_TO_DEFAULT_DOCTYPE[event_type]
	explicit_source_dt = raw_event.get("source_doctype")
	doc_dt = doc_dict.get("doctype")

	if explicit_source_dt is not None:
		if not isinstance(explicit_source_dt, str) or not explicit_source_dt.strip():
			return None, _reject_event(
				input_idx=input_idx,
				event_id=event_id,
				branch_seq_id=branch_seq_id,
				error_code="INVALID_PAYLOAD",
				message="Field 'source_doctype' must be a non-empty string when provided.",
			)
		source_doctype = explicit_source_dt.strip()
	elif isinstance(doc_dt, str) and doc_dt.strip():
		source_doctype = doc_dt.strip()
	else:
		source_doctype = expected_default_doctype

	if len(source_doctype) > MAX_IDENTIFIER_LEN:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_PAYLOAD",
			message="Field 'source_doctype' exceeds 140 characters.",
		)

	if isinstance(doc_dt, str) and doc_dt.strip() and doc_dt.strip() != source_doctype:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_PAYLOAD",
			message=f"Mismatched doctype: source_doctype '{source_doctype}' != payload.doc.doctype '{doc_dt.strip()}'.",
		)

	explicit_source_dn = raw_event.get("source_docname")
	doc_name = doc_dict.get("name")
	source_docname: str | None = None
	if explicit_source_dn is not None:
		if not isinstance(explicit_source_dn, str) or not explicit_source_dn.strip():
			return None, _reject_event(
				input_idx=input_idx,
				event_id=event_id,
				branch_seq_id=branch_seq_id,
				error_code="INVALID_PAYLOAD",
				message="Field 'source_docname' must be a non-empty string when provided.",
			)
		source_docname = explicit_source_dn.strip()
	elif isinstance(doc_name, str) and doc_name.strip():
		source_docname = doc_name.strip()

	if source_docname and len(source_docname) > MAX_IDENTIFIER_LEN:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_PAYLOAD",
			message="Field 'source_docname' exceeds 140 characters.",
		)

	if (
		source_docname
		and isinstance(doc_name, str)
		and doc_name.strip()
		and doc_name.strip() != source_docname
	):
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_PAYLOAD",
			message=f"Mismatched docname: source_docname '{source_docname}' != payload.doc.name '{doc_name.strip()}'.",
		)

	if "branch_id" in doc_dict:
		doc_branch = doc_dict.get("branch_id")
		if not isinstance(doc_branch, str) or not doc_branch.strip():
			return None, _reject_event(
				input_idx=input_idx,
				event_id=event_id,
				branch_seq_id=branch_seq_id,
				error_code="MISSING_BRANCH_ID",
				message="Field 'payload.doc.branch_id' cannot be empty when provided.",
			)
		if doc_branch.strip() != authenticated_branch_id:
			return None, _reject_event(
				input_idx=input_idx,
				event_id=event_id,
				branch_seq_id=branch_seq_id,
				error_code="BRANCH_ID_MISMATCH",
				message=f"payload.doc.branch_id '{doc_branch}' does not match authenticated branch '{authenticated_branch_id}'.",
			)

	# Parse optional posting_datetime and merge_log posting date/time metadata
	posting_datetime: datetime | None = None
	try:
		if raw_event.get("posting_datetime"):
			posting_datetime = get_datetime(raw_event["posting_datetime"])
		elif doc_dict.get("posting_date"):
			p_date = str(getdate(doc_dict["posting_date"]))
			p_time = str(get_time(doc_dict["posting_time"])) if doc_dict.get("posting_time") else "00:00:00"
			posting_datetime = get_datetime(f"{p_date} {p_time}")
	except Exception:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_PAYLOAD",
			message="Invalid posting_datetime / posting_date / posting_time value.",
		)

	merge_log_posting_date: date | None = None
	merge_log_posting_time: str | None = None
	try:
		raw_ml_date = raw_event.get("merge_log_posting_date")
		if raw_ml_date:
			merge_log_posting_date = getdate(raw_ml_date)
		elif event_type == "POS Invoice" and doc_dict.get("posting_date"):
			merge_log_posting_date = getdate(doc_dict["posting_date"])

		raw_ml_time = raw_event.get("merge_log_posting_time")
		if raw_ml_time:
			merge_log_posting_time = str(get_time(raw_ml_time))
		elif event_type == "POS Invoice" and doc_dict.get("posting_time"):
			merge_log_posting_time = str(get_time(doc_dict["posting_time"]))
	except Exception:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_PAYLOAD",
			message="Invalid merge_log_posting_date or merge_log_posting_time value.",
		)

	dependencies, dep_err = _extract_dependencies(
		raw_event.get("depends_on"),
		event_type,
		source_doctype,
		source_docname,
		doc_dict,
	)
	if dep_err is not None or dependencies is None:
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_DEPENDENCY",
			message=dep_err or "Invalid dependency specification.",
		)

	try:
		canonical_json = compute_canonical_payload_json(payload_dict)
	except (TypeError, ValueError):
		return None, _reject_event(
			input_idx=input_idx,
			event_id=event_id,
			branch_seq_id=branch_seq_id,
			error_code="INVALID_PAYLOAD",
			message="Payload cannot be canonically JSON-serialized.",
		)

	payload_hash = compute_canonical_payload_hash(canonical_json)

	return (
		ParsedStage1Event(
			input_idx=input_idx,
			event_id=event_id,
			branch_id=authenticated_branch_id,
			branch_seq_id=branch_seq_id,
			event_type=event_type,
			owner_user=owner_user,
			source_doctype=source_doctype,
			source_docname=source_docname,
			stage2_priority=EVENT_TYPE_TO_STAGE2_PRIORITY[event_type],
			posting_datetime=posting_datetime,
			merge_log_posting_date=merge_log_posting_date,
			merge_log_posting_time=merge_log_posting_time,
			payload_json=canonical_json,
			payload_hash=payload_hash,
			dependencies=dependencies,
		),
		None,
	)


def _fetch_user_branch_map(raw_events: list[Any]) -> dict[str, dict[str, Any]]:
	"""Batch-fetch ``User.branch_id`` and ``User.enabled`` for all non-Administrator owners."""
	owners: set[str] = set()
	for ev in raw_events:
		if not isinstance(ev, dict):
			continue
		raw_owner = ev.get("owner") if ev.get("owner") is not None else ev.get("owner_user")
		if isinstance(raw_owner, str):
			owner = raw_owner.strip()
			if owner and owner != "Administrator" and len(owner) <= MAX_IDENTIFIER_LEN:
				owners.add(owner)

	if not owners:
		return {}

	rows = frappe.db.sql(
		"""
		SELECT `name`, `branch_id`, `enabled`
		FROM `tabUser`
		WHERE `name` IN %s
		""",
		(tuple(sorted(owners)),),
		as_dict=True,
	)
	return {
		row["name"]: {"branch_id": row.get("branch_id"), "enabled": cint(row.get("enabled"))}
		for row in rows
	}


def _ensure_branch_metadata_rows(branch_id: str) -> None:
	"""Ensure branch fairness/cursor/non-stock lane rows exist outside the L3->L7->L8 batch tx."""
	fairness_exists = frappe.db.sql(
		"SELECT 1 FROM `jk_sync_branch_fairness` WHERE `branch_id` = %s LIMIT 1",
		(branch_id,),
	)
	cursor_exists = frappe.db.sql(
		"SELECT 1 FROM `jk_sync_branch_cursor` WHERE `branch_id` = %s LIMIT 1",
		(branch_id,),
	)
	non_stock_key = f"S3::NON_STOCK::{branch_id}"
	lane_exists = frappe.db.sql(
		"SELECT 1 FROM `jk_sync_stage3_group` WHERE `group_key` = %s LIMIT 1",
		(non_stock_key,),
	)

	if fairness_exists and cursor_exists and lane_exists:
		# Release any read snapshot before opening strict_sync_transaction
		frappe.db.rollback()
		return

	now = frappe.utils.now_datetime()
	if not cursor_exists:
		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_branch_cursor`
				(`branch_id`, `last_seq`, `min_retained_seq`, `updated_at`)
			VALUES (%s, 0, 0, %s)
			""",
			(branch_id, now),
		)
	if not fairness_exists:
		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_branch_fairness`
				(`branch_id`, `last_dispatched_at`, `updated_at`)
			VALUES (%s, %s, %s)
			""",
			(branch_id, EPOCH_TIMESTAMP, now),
		)
	if not lane_exists:
		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_stage3_group`
				(`group_key`, `lane_type`, `warehouse`, `branch_id`, `status`, `fence_version`, `last_served_at`)
			VALUES (%s, 'NON_STOCK', NULL, %s, 'IDLE', 0, %s)
			""",
			(non_stock_key, branch_id, EPOCH_TIMESTAMP),
		)
	frappe.db.commit()


def _resolve_duplicate_collision(ev: ParsedStage1Event) -> dict[str, Any]:
	"""Resolve a 1062 unique-key collision via locking current reads (LOCK IN SHARE MODE).

	Using ``LOCK IN SHARE MODE`` (current read on L3) guarantees visibility of rows committed by
	a concurrent Stage 1 request after our REPEATABLE READ snapshot began.
	"""
	existing_by_event = frappe.db.sql(
		"""
		SELECT
			`event_id`,
			`branch_id`,
			`branch_seq_id`,
			`event_type`,
			`status`,
			`payload_hash`,
			`legacy_hash_missing`
		FROM `tabBranch Sync Inbox`
		WHERE `event_id` = %s
		LOCK IN SHARE MODE
		""",
		(ev.event_id,),
		as_dict=True,
	)

	if existing_by_event:
		row = existing_by_event[0]
		same_branch = row.get("branch_id") == ev.branch_id
		existing_hash = row.get("payload_hash")
		same_hash = (existing_hash == ev.payload_hash) or (
			cint(row.get("legacy_hash_missing")) == 1 and not existing_hash
		)
		existing_type = row.get("event_type")
		same_type = (not existing_type) or (existing_type == ev.event_type)
		existing_seq = row.get("branch_seq_id")
		same_seq = (existing_seq is None) or (int(existing_seq) == ev.branch_seq_id)

		if same_branch and same_hash and same_type and same_seq:
			return {
				"index": ev.input_idx,
				"event_id": ev.event_id,
				"branch_seq_id": ev.branch_seq_id,
				"status": "DUPLICATE_ACK",
				"inbox_status": row.get("status"),
				"message": "Event already persisted in Inbox.",
			}

		mismatch_reasons: list[str] = []
		if not same_branch:
			mismatch_reasons.append("branch_id")
		if not same_hash:
			mismatch_reasons.append("payload_hash")
		if not same_type:
			mismatch_reasons.append("event_type")
		if not same_seq:
			mismatch_reasons.append("branch_seq_id")

		return _reject_event(
			input_idx=ev.input_idx,
			event_id=ev.event_id,
			branch_seq_id=ev.branch_seq_id,
			error_code="EVENT_ID_CONFLICT",
			message=f"EVENT_ID_REUSE_WITH_DIFFERENT_PAYLOAD: conflicting fields ({', '.join(mismatch_reasons)}).",
		)

	existing_by_seq = frappe.db.sql(
		"""
		SELECT `event_id`, `branch_id`, `branch_seq_id`, `status`
		FROM `tabBranch Sync Inbox`
		WHERE `branch_id` = %s AND `branch_seq_id` = %s
		LOCK IN SHARE MODE
		""",
		(ev.branch_id, ev.branch_seq_id),
		as_dict=True,
	)

	if existing_by_seq:
		holder = existing_by_seq[0]
		return _reject_event(
			input_idx=ev.input_idx,
			event_id=ev.event_id,
			branch_seq_id=ev.branch_seq_id,
			error_code="DUPLICATE_BRANCH_SEQ_ID",
			message=(
				f"Sequence {ev.branch_seq_id} for branch '{ev.branch_id}' is already assigned to "
				f"event '{holder.get('event_id')}'."
			),
		)

	# Should be unreachable after 1062 on current read; fail closed if encountered
	return _reject_event(
		input_idx=ev.input_idx,
		event_id=ev.event_id,
		branch_seq_id=ev.branch_seq_id,
		error_code="DUPLICATE_CONFLICT",
		message="Unique key collision could not be attributed to an existing row.",
	)


def _persist_dependencies_for_accepted_events(
	accepted_events: list[ParsedStage1Event],
	now: datetime,
) -> dict[str, str]:
	"""Persist dependency edges following strict L7 (sorted doc_key) -> L8 order.

	Returns mapping ``event_id -> resulting_inbox_status`` for events whose status changed
	(e.g. immediately ``BLOCKED_BY_DEPENDENCY`` when an upstream anchor is already dead-lettered).
	"""
	all_doc_keys: set[str] = set()
	for ev in accepted_events:
		for dep in ev.dependencies:
			all_doc_keys.add(dep.doc_key)

	if not all_doc_keys:
		return {}

	# L7: acquire share locks on jk_sync_dep_anchor in strictly ascending doc_key order
	anchors: dict[str, dict[str, Any]] = {}
	for doc_key in sorted(all_doc_keys):
		rows = frappe.db.sql(
			"""
			SELECT
				`doc_key`,
				`stage2_done`,
				`processed`,
				`own_dead_letter_event_id`,
				`blocked_by_upstream`
			FROM `jk_sync_dep_anchor`
			WHERE `doc_key` = %s
			LOCK IN SHARE MODE
			""",
			(doc_key,),
			as_dict=True,
		)
		if rows:
			anchors[doc_key] = rows[0]

	status_overrides: dict[str, str] = {}

	# L8: insert dependency rows and update already-held uncommitted L3 Inbox rows
	for ev in accepted_events:
		if not ev.dependencies:
			continue

		unmet_s2 = 0
		unmet_s3 = 0
		blocked_reasons: list[str] = []

		for dep in ev.dependencies:
			anchor = anchors.get(dep.doc_key)
			if dep.required_stage == "STAGE2":
				satisfied = bool(anchor and cint(anchor.get("stage2_done")) == 1)
			else:
				satisfied = bool(anchor and cint(anchor.get("processed")) == 1)

			if anchor and (anchor.get("own_dead_letter_event_id") or cint(anchor.get("blocked_by_upstream")) == 1):
				reason_ref = anchor.get("own_dead_letter_event_id") or dep.doc_key
				blocked_reasons.append(f"{dep.doc_key} ({reason_ref})")

			frappe.db.sql(
				"""
				INSERT INTO `jk_sync_dependency` (
					`event_id`,
					`branch_id`,
					`depends_on_doctype`,
					`depends_on_name`,
					`required_stage`,
					`applies_to_stage`,
					`is_satisfied`,
					`satisfied_at`,
					`created_at`
				)
				VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
				""",
				(
					ev.event_id,
					ev.branch_id,
					dep.depends_on_doctype,
					dep.depends_on_name,
					dep.required_stage,
					dep.applies_to_stage,
					1 if satisfied else 0,
					now if satisfied else None,
					now,
				),
			)

			if not satisfied:
				if dep.applies_to_stage == "STAGE2":
					unmet_s2 += 1
				else:
					unmet_s3 += 1

		new_status = "BLOCKED_BY_DEPENDENCY" if blocked_reasons else "RECEIVED"
		blocked_summary = (
			f"Blocked by upstream failed dependency: {', '.join(blocked_reasons)}"[:500]
			if blocked_reasons
			else None
		)

		if unmet_s2 > 0 or unmet_s3 > 0 or blocked_reasons:
			frappe.db.sql(
				"""
				UPDATE `tabBranch Sync Inbox`
				SET
					`unmet_stage2_deps` = %s,
					`unmet_stage3_deps` = %s,
					`status` = %s,
					`blocked_reason_summary` = %s
				WHERE `name` = %s
				""",
				(unmet_s2, unmet_s3, new_status, blocked_summary, ev.event_id),
			)
			if new_status != "RECEIVED":
				status_overrides[ev.event_id] = new_status

	return status_overrides


def _persist_candidates_in_strict_tx(
	candidates: list[ParsedStage1Event],
) -> tuple[dict[int, dict[str, Any]], bool]:
	"""Persist validated batch candidates inside one strict_sync_transaction (L3 -> L7 -> L8)."""
	now = frappe.utils.now_datetime()
	tx_results: dict[int, dict[str, Any]] = {}
	accepted_events: list[ParsedStage1Event] = []

	with strict_sync_transaction(
		max_statement_time=STAGE1_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE1_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	) as tx_ctx:
		# L3: insert candidates in strictly ascending event_id order (stable on input_idx)
		for pos, ev in enumerate(candidates):
			sp_name = f"sp_s1_{pos}"
			frappe.db.savepoint(sp_name)
			try:
				frappe.db.sql(
					"""
					INSERT INTO `tabBranch Sync Inbox` (
						`name`,
						`creation`,
						`modified`,
						`modified_by`,
						`owner`,
						`docstatus`,
						`idx`,
						`event_id`,
						`branch_id`,
						`branch_seq_id`,
						`event_type`,
						`status`,
						`payload_hash`,
						`source_doctype`,
						`source_docname`,
						`owner_user`,
						`stage2_priority`,
						`unmet_stage2_deps`,
						`unmet_stage3_deps`,
						`posting_datetime`,
						`merge_log_posting_date`,
						`merge_log_posting_time`,
						`fence_version`,
						`retry_count`,
						`warehouses_verified`,
						`migrated_v2`,
						`awaiting_legacy_payload`,
						`legacy_hash_missing`,
						`payload`
					)
					VALUES (
						%s, %s, %s, %s, %s, 0, 0,
						%s, %s, %s, %s, 'RECEIVED', %s,
						%s, %s, %s, %s, 0, 0,
						%s, %s, %s,
						0, 0, 0, 1, 0, 0, %s
					)
					""",
					(
						ev.event_id,
						now,
						now,
						ev.owner_user,
						ev.owner_user,
						ev.event_id,
						ev.branch_id,
						ev.branch_seq_id,
						ev.event_type,
						ev.payload_hash,
						ev.source_doctype,
						ev.source_docname,
						ev.owner_user,
						ev.stage2_priority,
						ev.posting_datetime,
						ev.merge_log_posting_date,
						ev.merge_log_posting_time,
						ev.payload_json,
					),
				)
				frappe.db.release_savepoint(sp_name)
				accepted_events.append(ev)
				tx_results[ev.input_idx] = {
					"index": ev.input_idx,
					"event_id": ev.event_id,
					"branch_seq_id": ev.branch_seq_id,
					"status": "ACCEPTED",
					"inbox_status": "RECEIVED",
					"message": "Accepted and persisted to Inbox.",
				}
			except Exception as exc:
				if not _is_duplicate_key_error(exc):
					raise
				frappe.db.rollback(save_point=sp_name)
				frappe.db.release_savepoint(sp_name)
				tx_results[ev.input_idx] = _resolve_duplicate_collision(ev)

		# L7 -> L8: persist explicit & derived dependency rows for newly accepted events
		if accepted_events:
			status_overrides = _persist_dependencies_for_accepted_events(accepted_events, now)
			if status_overrides:
				for ev in accepted_events:
					if ev.event_id in status_overrides:
						tx_results[ev.input_idx]["inbox_status"] = status_overrides[ev.event_id]

			# L11: durable status-change feed inside the same Stage 1 transaction
			from jk_sync.sync.status_feed import append_status_changes_in_tx

			append_status_changes_in_tx(
				[
					{
						"branch_id": ev.branch_id,
						"event_id": ev.event_id,
						"status": tx_results[ev.input_idx]["inbox_status"],
						"changed_at": now,
					}
					for ev in accepted_events
				],
				now=now,
			)

	return tx_results, tx_ctx.committed


def _dispatch_stage2_after_stage1_commit() -> None:
	"""Trigger Stage 2 RQ worker cleanly after Stage 1 commit without failing committed ingestion."""
	try:
		from jk_sync.sync.stage2_worker import enqueue_stage2_worker_pass

		enqueue_stage2_worker_pass(
			enqueue_after_commit=False,
			deduplicate=True,
			require_enabled=True,
			raise_on_error=False,
		)
	except Exception:
		frappe.logger("jk_sync").warning(
			"Stage 1 post-commit Stage 2 dispatch failed cleanly; fallback cron sweep will recover",
			exc_info=True,
		)


def ingest_sync_batch(
	authenticated_branch_id: str,
	batch_payload: dict[str, Any],
) -> dict[str, Any]:
	"""Validate and durably persist one authenticated branch's Stage 1 batch.

	Partial-batch policy:
	- Batch-level structural/ownership errors fail the entire request (HTTP 400/403, 0 rows written).
	- Individual event validation/conflict errors reject only those events (status ``REJECTED``)
	  while valid events in the same batch commit atomically in one ``strict_sync_transaction``.
	- Unhandled DB/commit errors roll back the entire transaction and raise (converted to HTTP 500
	  by the HTTP wrapper) so a success acknowledgment is never returned before durable commit.
	"""
	if not isinstance(batch_payload, dict):
		_set_http_status(400)
		return {
			"status": "REJECTED",
			"error_code": "INVALID_BATCH_PAYLOAD",
			"message": "Batch payload must be a JSON object.",
		}

	top_branch_id = batch_payload.get("branch_id")
	if top_branch_id is not None:
		if not isinstance(top_branch_id, str) or top_branch_id.strip() != authenticated_branch_id:
			_set_http_status(403)
			return {
				"status": "REJECTED",
				"error_code": "BRANCH_ID_MISMATCH",
				"message": (
					f"Batch branch_id '{top_branch_id}' does not match authenticated branch "
					f"'{authenticated_branch_id}'."
				),
			}

	raw_events = batch_payload.get("events")
	if not isinstance(raw_events, list):
		_set_http_status(400)
		return {
			"status": "REJECTED",
			"error_code": "INVALID_EVENTS_LIST",
			"message": "Batch payload must contain an 'events' array.",
		}

	if len(raw_events) == 0:
		_set_http_status(400)
		return {
			"status": "REJECTED",
			"error_code": "EMPTY_BATCH",
			"message": "Batch 'events' array must contain at least one event.",
		}

	if len(raw_events) > MAX_BATCH_SIZE:
		_set_http_status(400)
		return {
			"status": "REJECTED",
			"error_code": "BATCH_TOO_LARGE",
			"message": f"Batch contains {len(raw_events)} events; maximum allowed is {MAX_BATCH_SIZE}.",
		}

	user_branch_map = _fetch_user_branch_map(raw_events)

	results_by_index: dict[int, dict[str, Any]] = {}
	valid_events_in_input_order: list[ParsedStage1Event] = []

	for idx, raw_event in enumerate(raw_events):
		parsed, err_result = _parse_and_validate_event(
			raw_event,
			input_idx=idx,
			authenticated_branch_id=authenticated_branch_id,
			user_branch_map=user_branch_map,
		)
		if err_result is not None or parsed is None:
			results_by_index[idx] = err_result  # type: ignore[assignment]
		else:
			valid_events_in_input_order.append(parsed)

	# Deterministically detect intra-batch branch_seq_id collisions across DIFFERENT event_ids
	# in caller input order before sorting unique DB candidates by event_id ASC (L3 order).
	seen_seq_owner: dict[int, str] = {}
	db_candidates: list[ParsedStage1Event] = []
	for ev in valid_events_in_input_order:
		existing_owner_event_id = seen_seq_owner.get(ev.branch_seq_id)
		if existing_owner_event_id is not None and existing_owner_event_id != ev.event_id:
			results_by_index[ev.input_idx] = _reject_event(
				input_idx=ev.input_idx,
				event_id=ev.event_id,
				branch_seq_id=ev.branch_seq_id,
				error_code="DUPLICATE_BRANCH_SEQ_ID",
				message=(
					f"Sequence {ev.branch_seq_id} for branch '{ev.branch_id}' is already assigned to "
					f"earlier batch event '{existing_owner_event_id}'."
				),
			)
		else:
			seen_seq_owner.setdefault(ev.branch_seq_id, ev.event_id)
			db_candidates.append(ev)

	if db_candidates:
		# Sort by (event_id ASC, input_idx ASC) for strict L3 lock ordering while preserving
		# input-order resolution for intra-batch duplicate event_ids.
		db_candidates.sort(key=lambda item: (item.event_id, item.input_idx))

		_ensure_branch_metadata_rows(authenticated_branch_id)

		attempt = 0
		while True:
			attempt += 1
			try:
				tx_results, committed = _persist_candidates_in_strict_tx(db_candidates)
				if not committed:
					raise RuntimeError("Stage 1 transaction exited without confirmed durable commit.")
				results_by_index.update(tx_results)
				break
			except Exception as exc:
				if _is_transient_lock_error(exc) and attempt < MAX_DEADLOCK_RETRIES:
					time.sleep(random.uniform(0.01, 0.05))
					continue
				raise

	ordered_results = [results_by_index[i] for i in range(len(raw_events))]
	accepted_count = sum(1 for r in ordered_results if r["status"] == "ACCEPTED")
	duplicate_count = sum(1 for r in ordered_results if r["status"] == "DUPLICATE_ACK")
	rejected_count = sum(1 for r in ordered_results if r["status"] == "REJECTED")

	if accepted_count > 0:
		_dispatch_stage2_after_stage1_commit()

	try:
		from jk_sync.sync.heartbeat import record_metric_bucket

		record_metric_bucket(
			role="CLOUD",
			branch_id=authenticated_branch_id,
			event_type="ALL",
			accepted=accepted_count,
			rejected=rejected_count,
		)
	except Exception:
		pass

	if rejected_count == 0:
		batch_status = "OK"
	elif accepted_count == 0 and duplicate_count == 0:
		batch_status = "REJECTED"
	else:
		batch_status = "PARTIAL"

	_set_http_status(200)
	return {
		"status": batch_status,
		"branch_id": authenticated_branch_id,
		"summary": {
			"total": len(ordered_results),
			"accepted": accepted_count,
			"duplicate": duplicate_count,
			"rejected": rejected_count,
		},
		"results": ordered_results,
	}


def handle_receive_sync_batch_request() -> dict[str, Any]:
	"""HTTP entry point handler invoked by ``jk_sync.api.receiver.receive_sync_batch``."""
	try:
		request = getattr(frappe, "request", None)
		if request is None:
			_set_http_status(400)
			return {
				"status": "REJECTED",
				"error_code": "MISSING_REQUEST",
				"message": "HTTP request context is missing.",
			}

		raw_body = request.get_data() or b""
		branch_id, auth_error = _authenticate_branch_request(request.headers, raw_body)
		if auth_error is not None or not branch_id:
			return auth_error  # type: ignore[return-value]

		decoded_body, decode_error = _decode_request_body(
			raw_body,
			request.headers.get("Content-Encoding"),
		)
		if decode_error is not None or decoded_body is None:
			return decode_error  # type: ignore[return-value]

		try:
			batch_payload = json.loads(decoded_body.decode("utf-8"))
		except Exception:
			_set_http_status(400)
			return {
				"status": "REJECTED",
				"error_code": "INVALID_JSON",
				"message": "Request body is not valid UTF-8 JSON.",
			}

		return ingest_sync_batch(branch_id, batch_payload)

	except Exception as exc:
		_set_http_status(500)
		try:
			frappe.log_error(
				title="Sync v2 Stage 1 Batch Ingest Error",
				message=frappe.get_traceback(),
			)
		except Exception:
			pass
		return {
			"status": "ERROR",
			"error_code": "BATCH_PERSISTENCE_ERROR",
			"message": f"Batch persistence failed and was rolled back: {exc}",
		}
