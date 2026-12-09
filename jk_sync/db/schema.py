"""Idempotent MariaDB schema, sequence, custom field, and seed setup for Sync v2 (Phase 1A).

All custom operational tables use the ``jk_sync_`` prefix (without ``tab``) so they remain
outside Frappe's DocType table sync while sharing the same MariaDB database and transactions.
"""

from __future__ import annotations

import frappe
from frappe.custom.doctype.custom_field.custom_field import create_custom_fields

OUTBOX_SEQUENCE_NAME = "jk_sync_local_outbox_seq"
MIN_SEQUENCE_START = 1_000_000
SEQUENCE_HEADROOM = 100_000
EPOCH_TIMESTAMP = "1970-01-01 00:00:00.000000"

LEGACY_MIGRATED_CUSTOM_FIELDS = (
	"Branch Sync Outbox-depends_on",
	"Branch Sync Inbox-locked_at",
	"Branch Sync Inbox-claim_token",
)

LEGACY_MIGRATED_PROPERTY_SETTERS = (
	"Branch Sync Inbox-main-field_order",
)

RAW_TABLE_DDLS: tuple[tuple[str, str], ...] = (
	(
		"jk_sync_branch_fairness",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_branch_fairness` (
			`branch_id` VARCHAR(140) NOT NULL,
			`last_dispatched_at` DATETIME(6) NOT NULL DEFAULT '1970-01-01 00:00:00.000000',
			`updated_at` DATETIME(6) NOT NULL,
			PRIMARY KEY (`branch_id`),
			KEY `idx_fairness_dispatch` (`last_dispatched_at`, `branch_id`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_stage2_worker_lease",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_stage2_worker_lease` (
			`worker_id` VARCHAR(160) NOT NULL,
			`branch_id` VARCHAR(140) NOT NULL,
			`claim_token` VARCHAR(64) NOT NULL,
			`lease_expires_at` DATETIME(6) NOT NULL,
			`created_at` DATETIME(6) NOT NULL,
			PRIMARY KEY (`worker_id`),
			KEY `idx_s2_lease_branch_exp` (`branch_id`, `lease_expires_at`),
			KEY `idx_s2_lease_exp` (`lease_expires_at`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_stage3_group",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_stage3_group` (
			`group_key` VARCHAR(255) NOT NULL,
			`lane_type` VARCHAR(16) NOT NULL,
			`warehouse` VARCHAR(140) NULL,
			`branch_id` VARCHAR(140) NULL,
			`status` VARCHAR(16) NOT NULL DEFAULT 'IDLE',
			`locked_by` VARCHAR(160) NULL,
			`claim_token` VARCHAR(64) NULL,
			`current_event_id` VARCHAR(140) NULL,
			`lease_expires_at` DATETIME(6) NULL,
			`fence_version` BIGINT UNSIGNED NOT NULL DEFAULT 0,
			`last_served_at` DATETIME(6) NOT NULL DEFAULT '1970-01-01 00:00:00.000000',
			PRIMARY KEY (`group_key`),
			KEY `idx_s3_claimable` (`status`, `lease_expires_at`, `last_served_at`),
			KEY `idx_s3_event` (`current_event_id`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_dep_anchor",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_dep_anchor` (
			`doc_key` VARCHAR(285) NOT NULL,
			`stage2_done` TINYINT(1) NOT NULL DEFAULT 0,
			`processed` TINYINT(1) NOT NULL DEFAULT 0,
			`own_dead_letter_event_id` VARCHAR(140) NULL,
			`blocked_by_upstream` TINYINT(1) NOT NULL DEFAULT 0,
			`updated_at` DATETIME(6) NOT NULL,
			PRIMARY KEY (`doc_key`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_dependency",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_dependency` (
			`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
			`event_id` VARCHAR(140) NOT NULL,
			`branch_id` VARCHAR(140) NOT NULL,
			`depends_on_doctype` VARCHAR(140) NOT NULL,
			`depends_on_name` VARCHAR(140) NOT NULL,
			`required_stage` VARCHAR(16) NOT NULL,
			`applies_to_stage` VARCHAR(16) NOT NULL,
			`is_satisfied` TINYINT(1) NOT NULL DEFAULT 0,
			`satisfied_at` DATETIME(6) NULL,
			`created_at` DATETIME(6) NOT NULL,
			PRIMARY KEY (`id`),
			UNIQUE KEY `uq_event_dep` (
				`event_id`,
				`depends_on_doctype`,
				`depends_on_name`,
				`required_stage`,
				`applies_to_stage`
			),
			KEY `idx_upstream_unsat` (
				`depends_on_doctype`,
				`depends_on_name`,
				`required_stage`,
				`is_satisfied`,
				`event_id`
			),
			KEY `idx_upstream_event` (
				`depends_on_doctype`,
				`depends_on_name`,
				`event_id`
			),
			KEY `idx_event_stage_unsat` (
				`event_id`,
				`applies_to_stage`,
				`is_satisfied`
			)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_dep_recompute",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_dep_recompute` (
			`event_id` VARCHAR(140) NOT NULL,
			`created_at` DATETIME(6) NOT NULL,
			PRIMARY KEY (`event_id`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_dlq_runner_lock",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_dlq_runner_lock` (
			`id` TINYINT UNSIGNED NOT NULL,
			`locked_by` VARCHAR(160) NULL,
			`claim_token` VARCHAR(64) NULL,
			`lease_expires_at` DATETIME(6) NULL,
			`fence_version` BIGINT UNSIGNED NOT NULL DEFAULT 0,
			PRIMARY KEY (`id`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_dlq_propagation",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_dlq_propagation` (
			`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
			`action` VARCHAR(16) NOT NULL,
			`root_doctype` VARCHAR(140) NOT NULL,
			`root_docname` VARCHAR(140) NOT NULL,
			`last_event_id` VARCHAR(140) NOT NULL DEFAULT '',
			`status` VARCHAR(16) NOT NULL DEFAULT 'PENDING',
			`created_at` DATETIME(6) NOT NULL,
			`updated_at` DATETIME(6) NOT NULL,
			PRIMARY KEY (`id`),
			KEY `idx_dlq_prop_pending` (`status`, `id`),
			KEY `idx_dlq_prop_root` (`root_doctype`, `root_docname`, `status`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_branch_cursor",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_branch_cursor` (
			`branch_id` VARCHAR(140) NOT NULL,
			`last_seq` BIGINT UNSIGNED NOT NULL DEFAULT 0,
			`min_retained_seq` BIGINT UNSIGNED NOT NULL DEFAULT 0,
			`updated_at` DATETIME(6) NOT NULL,
			PRIMARY KEY (`branch_id`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_status_change",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_status_change` (
			`branch_id` VARCHAR(140) NOT NULL,
			`cursor_seq` BIGINT UNSIGNED NOT NULL,
			`event_id` VARCHAR(140) NOT NULL,
			`status` VARCHAR(32) NOT NULL,
			`remote_doctype` VARCHAR(140) NULL,
			`remote_docname` VARCHAR(140) NULL,
			`consolidated_sales_invoice` VARCHAR(140) NULL,
			`error_summary` VARCHAR(500) NULL,
			`changed_at` DATETIME(6) NOT NULL,
			PRIMARY KEY (`branch_id`, `cursor_seq`),
			KEY `idx_status_event_id` (`event_id`),
			KEY `idx_status_changed_at` (`changed_at`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_runtime_lock",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_runtime_lock` (
			`lock_name` VARCHAR(64) NOT NULL,
			`locked_by` VARCHAR(160) NULL,
			`claim_token` VARCHAR(64) NULL,
			`lease_expires_at` DATETIME(6) NULL,
			`fence_version` BIGINT UNSIGNED NOT NULL DEFAULT 0,
			`updated_at` DATETIME(6) NOT NULL,
			PRIMARY KEY (`lock_name`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_worker_heartbeat",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_worker_heartbeat` (
			`worker_id` VARCHAR(160) NOT NULL,
			`worker_type` VARCHAR(48) NOT NULL,
			`queue_name` VARCHAR(64) NOT NULL,
			`node_name` VARCHAR(140) NOT NULL,
			`pid` INT NULL,
			`role` VARCHAR(16) NOT NULL,
			`state` VARCHAR(24) NOT NULL DEFAULT 'IDLE',
			`started_at` DATETIME(6) NULL,
			`last_heartbeat_at` DATETIME(6) NOT NULL,
			`current_job_id` VARCHAR(140) NULL,
			`current_event_id` VARCHAR(140) NULL,
			`current_job_started_at` DATETIME(6) NULL,
			`last_completed_job` VARCHAR(140) NULL,
			`last_completed_at` DATETIME(6) NULL,
			`success_count` BIGINT UNSIGNED NOT NULL DEFAULT 0,
			`failure_count` BIGINT UNSIGNED NOT NULL DEFAULT 0,
			`last_error` VARCHAR(1000) NULL,
			`last_error_at` DATETIME(6) NULL,
			`redis_ok` TINYINT(1) NOT NULL DEFAULT 1,
			`db_ok` TINYINT(1) NOT NULL DEFAULT 1,
			`worker_version` VARCHAR(32) NULL,
			`extra_json` TEXT NULL,
			PRIMARY KEY (`worker_id`),
			KEY `idx_hb_role_beat` (`role`, `last_heartbeat_at`),
			KEY `idx_hb_queue_beat` (`queue_name`, `last_heartbeat_at`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_metrics_bucket",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_metrics_bucket` (
			`bucket_start` DATETIME NOT NULL,
			`role` VARCHAR(16) NOT NULL,
			`branch_id` VARCHAR(140) NOT NULL DEFAULT 'ALL',
			`event_type` VARCHAR(64) NOT NULL DEFAULT 'ALL',
			`accepted_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`rejected_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`processed_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`failed_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`retried_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`dead_letter_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`blocked_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`outbox_pending_gauge` INT UNSIGNED NOT NULL DEFAULT 0,
			`stage2_pending_gauge` INT UNSIGNED NOT NULL DEFAULT 0,
			`stage3_pending_gauge` INT UNSIGNED NOT NULL DEFAULT 0,
			`workers_online_gauge` INT UNSIGNED NOT NULL DEFAULT 0,
			`duration_sum_ms` BIGINT UNSIGNED NOT NULL DEFAULT 0,
			`duration_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`duration_max_ms` INT UNSIGNED NOT NULL DEFAULT 0,
			`error_categories_json` TEXT NULL,
			PRIMARY KEY (`bucket_start`, `role`, `branch_id`, `event_type`),
			KEY `idx_mb_role_time` (`role`, `bucket_start`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_cloud_master_poll",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_cloud_master_poll` (
			`branch_id` VARCHAR(140) NOT NULL,
			`last_poll_at` DATETIME(6) NOT NULL,
			`branch_cursor_sent` VARCHAR(64) NULL,
			`cloud_next_cursor` VARCHAR(64) NULL,
			`master_records_sent` INT UNSIGNED NOT NULL DEFAULT 0,
			`stock_deltas_sent` INT UNSIGNED NOT NULL DEFAULT 0,
			`rename_logs_sent` INT UNSIGNED NOT NULL DEFAULT 0,
			`has_more` TINYINT(1) NOT NULL DEFAULT 0,
			`last_status` VARCHAR(24) NOT NULL DEFAULT 'SUCCESS',
			`last_error` VARCHAR(500) NULL,
			PRIMARY KEY (`branch_id`),
			KEY `idx_cmp_poll` (`last_poll_at`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_master_apply_log",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_master_apply_log` (
			`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
			`branch_id` VARCHAR(140) NOT NULL,
			`batch_id` VARCHAR(64) NOT NULL,
			`reference_doctype` VARCHAR(140) NOT NULL,
			`reference_name` VARCHAR(140) NOT NULL,
			`action` VARCHAR(24) NOT NULL,
			`status` VARCHAR(16) NOT NULL,
			`error_message` VARCHAR(1000) NULL,
			`synced_at` DATETIME(6) NOT NULL,
			PRIMARY KEY (`id`),
			KEY `idx_mal_time` (`synced_at`),
			KEY `idx_mal_dt_st` (`reference_doctype`, `status`, `synced_at`),
			KEY `idx_mal_doc` (`reference_doctype`, `reference_name`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_master_poll_log",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_master_poll_log` (
			`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
			`branch_id` VARCHAR(140) NOT NULL,
			`polled_at` DATETIME(6) NOT NULL,
			`cursor_before` VARCHAR(64) NULL,
			`cursor_after` VARCHAR(64) NULL,
			`master_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`stock_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`rename_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`error_count` INT UNSIGNED NOT NULL DEFAULT 0,
			`duration_ms` INT UNSIGNED NOT NULL DEFAULT 0,
			`status` VARCHAR(24) NOT NULL,
			`error_message` VARCHAR(1000) NULL,
			PRIMARY KEY (`id`),
			KEY `idx_mpl_time` (`polled_at`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
	(
		"jk_sync_server_metrics",
		"""
		CREATE TABLE IF NOT EXISTS `jk_sync_server_metrics` (
			`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
			`sampled_at` DATETIME(6) NOT NULL,
			`role` VARCHAR(16) NOT NULL,
			`node_name` VARCHAR(140) NOT NULL,
			`cpu_pct` DECIMAL(6,2) NOT NULL DEFAULT 0.00,
			`iowait_pct` DECIMAL(6,2) NOT NULL DEFAULT 0.00,
			`load_1m` DECIMAL(8,2) NOT NULL DEFAULT 0.00,
			`load_5m` DECIMAL(8,2) NOT NULL DEFAULT 0.00,
			`load_15m` DECIMAL(8,2) NOT NULL DEFAULT 0.00,
			`ram_total_mb` INT UNSIGNED NOT NULL DEFAULT 0,
			`ram_used_mb` INT UNSIGNED NOT NULL DEFAULT 0,
			`ram_pct` DECIMAL(6,2) NOT NULL DEFAULT 0.00,
			`swap_pct` DECIMAL(6,2) NOT NULL DEFAULT 0.00,
			`disk_total_gb` DECIMAL(10,2) NOT NULL DEFAULT 0.00,
			`disk_used_gb` DECIMAL(10,2) NOT NULL DEFAULT 0.00,
			`disk_pct` DECIMAL(6,2) NOT NULL DEFAULT 0.00,
			`disk_read_kbps` DECIMAL(12,2) NOT NULL DEFAULT 0.00,
			`disk_write_kbps` DECIMAL(12,2) NOT NULL DEFAULT 0.00,
			`net_rx_kbps` DECIMAL(12,2) NOT NULL DEFAULT 0.00,
			`net_tx_kbps` DECIMAL(12,2) NOT NULL DEFAULT 0.00,
			`db_connections` INT UNSIGNED NOT NULL DEFAULT 0,
			`db_threads_running` INT UNSIGNED NOT NULL DEFAULT 0,
			`redis_used_mb` DECIMAL(10,2) NOT NULL DEFAULT 0.00,
			`sync_events_per_min` INT UNSIGNED NOT NULL DEFAULT 0,
			PRIMARY KEY (`id`),
			KEY `idx_hw_time` (`sampled_at`),
			KEY `idx_hw_role_time` (`role`, `sampled_at`),
			KEY `idx_hw_node_time` (`node_name`, `sampled_at`)
		) ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
		""",
	),
)

RAW_TABLE_NAMES: tuple[str, ...] = tuple(name for name, _ in RAW_TABLE_DDLS)


def ensure_raw_tables() -> None:
	"""Create missing Sync v2 operational MariaDB tables without no-op DDL commits."""
	existing_rows = frappe.db.sql(
		"""
		SELECT TABLE_NAME
		FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE()
			AND TABLE_NAME IN %s
		""",
		(RAW_TABLE_NAMES,),
	)
	existing = {row[0] for row in existing_rows}

	for table_name, ddl in RAW_TABLE_DDLS:
		if table_name not in existing:
			frappe.db.sql_ddl(ddl)


def ensure_outbox_payload_column() -> None:
	"""Normalize upgraded Outbox.payload columns to match fresh Long Text installs.

	Legacy installations created ``payload`` as MariaDB ``JSON`` (``longtext COLLATE utf8mb4_bin
	CHECK (json_valid(payload))``), which rejects empty strings (``''``) while fresh installs
	created from ``Long Text`` accept valid JSON, ``NULL``, and ``''``. Drop the legacy CHECK
	constraint and align collation to ``utf8mb4_unicode_ci`` once without touching existing data.
	"""
	if not frappe.db.table_exists("Branch Sync Outbox"):
		return

	check_rows = frappe.db.sql(
		"""
		SELECT 1
		FROM information_schema.CHECK_CONSTRAINTS
		WHERE CONSTRAINT_SCHEMA = DATABASE()
			AND TABLE_NAME = 'tabBranch Sync Outbox'
			AND CONSTRAINT_NAME = 'payload'
		LIMIT 1
		"""
	)
	col_rows = frappe.db.sql(
		"""
		SELECT DATA_TYPE, COLLATION_NAME
		FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE()
			AND TABLE_NAME = 'tabBranch Sync Outbox'
			AND COLUMN_NAME = 'payload'
		LIMIT 1
		""",
		as_dict=True,
	)
	if not col_rows:
		return

	needs_drop_check = bool(check_rows)
	col_info = col_rows[0]
	needs_col_normalize = (
		str(col_info.get("DATA_TYPE") or "").lower() != "longtext"
		or str(col_info.get("COLLATION_NAME") or "").lower() != "utf8mb4_unicode_ci"
	)

	if not needs_drop_check and not needs_col_normalize:
		return

	alter_clauses: list[str] = []
	if needs_drop_check:
		alter_clauses.append("DROP CONSTRAINT IF EXISTS `payload`")
	alter_clauses.append(
		"MODIFY COLUMN `payload` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci DEFAULT NULL"
	)
	frappe.db.sql_ddl(
		f"ALTER TABLE `tabBranch Sync Outbox` {', '.join(alter_clauses)}"
	)


def ensure_composite_indexes(doctype: str, index_defs: tuple[tuple[str, list[str]], ...]) -> None:
	"""Ensure composite indexes match exact column lists without issuing no-op DDL."""
	if not frappe.db.table_exists(doctype):
		return

	table_name = f"tab{doctype}"
	for index_name, fields in index_defs:
		rows = frappe.db.sql(
			f"""
			SELECT COLUMN_NAME
			FROM information_schema.STATISTICS
			WHERE TABLE_SCHEMA = DATABASE()
				AND TABLE_NAME = %s
				AND INDEX_NAME = %s
			ORDER BY SEQ_IN_INDEX ASC
			""",
			(table_name, index_name),
		)
		existing_cols = [row[0] for row in rows]
		if existing_cols == list(fields):
			continue

		cols_sql = ", ".join(f"`{col}`" for col in fields)
		if existing_cols:
			frappe.db.sql_ddl(
				f"ALTER TABLE `{table_name}` DROP INDEX `{index_name}`, ADD INDEX `{index_name}` ({cols_sql})"
			)
		else:
			frappe.db.sql_ddl(
				f"ALTER TABLE `{table_name}` ADD INDEX IF NOT EXISTS `{index_name}` ({cols_sql})"
			)


def _sequence_exists(sequence_name: str) -> bool:
	rows = frappe.db.sql(
		"""
		SELECT 1
		FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE()
			AND TABLE_NAME = %s
			AND TABLE_TYPE = 'SEQUENCE'
		LIMIT 1
		""",
		(sequence_name,),
	)
	return bool(rows)


def _compute_initial_outbox_sequence_start() -> int:
	"""Reserve range [1 .. start-1] for legacy Outbox backfill before live v2 IDs."""
	existing_count = 0
	existing_max_seq = 0

	if frappe.db.table_exists("Branch Sync Outbox"):
		count_rows = frappe.db.sql("SELECT COUNT(*) FROM `tabBranch Sync Outbox`")
		existing_count = int(count_rows[0][0] or 0) if count_rows else 0

		if frappe.db.has_column("Branch Sync Outbox", "seq_id"):
			max_rows = frappe.db.sql("SELECT COALESCE(MAX(`seq_id`), 0) FROM `tabBranch Sync Outbox`")
			existing_max_seq = int(max_rows[0][0] or 0) if max_rows else 0

	return max(
		MIN_SEQUENCE_START,
		existing_count * 2 + SEQUENCE_HEADROOM,
		existing_max_seq + 1,
	)


def ensure_outbox_sequence() -> None:
	"""Create the native MariaDB sequence for Local Outbox ordering once (idempotent)."""
	if _sequence_exists(OUTBOX_SEQUENCE_NAME):
		return

	start_val = int(_compute_initial_outbox_sequence_start())
	if start_val < 1:
		raise ValueError(f"Invalid start value for {OUTBOX_SEQUENCE_NAME}: {start_val}")

	frappe.db.sql_ddl(
		f"""
		CREATE SEQUENCE IF NOT EXISTS `{OUTBOX_SEQUENCE_NAME}`
			START WITH {start_val}
			INCREMENT BY 1
			MINVALUE 1
			NOCACHE
			NOCYCLE
		"""
	)


def ensure_doctype_indexes() -> None:
	"""Ensure all Sync v2 composite indexes exist on Outbox and Inbox tables."""
	from jk_sync.jahan_kodak_sync.doctype.branch_sync_inbox.branch_sync_inbox import (
		on_doctype_update as ensure_inbox_indexes,
	)
	from jk_sync.jahan_kodak_sync.doctype.branch_sync_outbox.branch_sync_outbox import (
		on_doctype_update as ensure_outbox_indexes,
	)

	if frappe.db.table_exists("Branch Sync Outbox"):
		ensure_outbox_indexes()
	if frappe.db.table_exists("Branch Sync Inbox"):
		ensure_inbox_indexes()


POS_OPENING_CUSTOM_FIELD_SPEC: dict[str, object] = {
	"fieldname": "custom_pos_opening_entry",
	"label": "POS Opening Entry",
	"fieldtype": "Link",
	"options": "POS Opening Entry",
	"insert_after": "pos_profile",
	"read_only": 1,
	"no_copy": 1,
	"search_index": 1,
	"module": "Jahan Kodak Sync",
}


def ensure_pos_invoice_custom_field() -> None:
	"""Ensure ``POS Invoice.custom_pos_opening_entry`` exists for shift-anchor tracking."""
	if not frappe.db.exists("DocType", "POS Invoice"):
		return

	existing = frappe.db.get_value(
		"Custom Field",
		"POS Invoice-custom_pos_opening_entry",
		["label", "fieldtype", "options", "insert_after", "read_only", "no_copy", "search_index", "module"],
		as_dict=True,
	)
	if (
		existing
		and frappe.db.has_column("POS Invoice", "custom_pos_opening_entry")
		and existing.get("label") == POS_OPENING_CUSTOM_FIELD_SPEC["label"]
		and existing.get("fieldtype") == POS_OPENING_CUSTOM_FIELD_SPEC["fieldtype"]
		and existing.get("options") == POS_OPENING_CUSTOM_FIELD_SPEC["options"]
		and existing.get("insert_after") == POS_OPENING_CUSTOM_FIELD_SPEC["insert_after"]
		and int(existing.get("read_only") or 0) == 1
		and int(existing.get("no_copy") or 0) == 1
		and int(existing.get("search_index") or 0) == 1
		and existing.get("module") == POS_OPENING_CUSTOM_FIELD_SPEC["module"]
	):
		return

	create_custom_fields({"POS Invoice": [POS_OPENING_CUSTOM_FIELD_SPEC.copy()]}, update=True)


def _collect_known_branches() -> list[str]:
	branches: set[str] = set()

	if frappe.db.table_exists("Cloud Branch Master"):
		rows = frappe.db.sql(
			"""
			SELECT DISTINCT COALESCE(NULLIF(branch_id, ''), name)
			FROM `tabCloud Branch Master`
			WHERE COALESCE(NULLIF(branch_id, ''), name) IS NOT NULL
			"""
		)
		branches.update(str(row[0]).strip() for row in rows if row and row[0])

	if frappe.db.table_exists("Branch Sync Inbox"):
		rows = frappe.db.sql(
			"""
			SELECT DISTINCT branch_id
			FROM `tabBranch Sync Inbox`
			WHERE branch_id IS NOT NULL AND branch_id != ''
			"""
		)
		branches.update(str(row[0]).strip() for row in rows if row and row[0])

	return sorted(b for b in branches if b)


SYNC_CONFIG_DEFAULTS: tuple[tuple[str, str], ...] = (
	("sync_v2_enabled", "0"),
	("batch_size", "100"),
	("last_status_cursor", "0"),
	("inbox_payload_retention_days", "45"),
	("status_change_retention_days", "30"),
)


def _seed_branch_sync_config_defaults() -> None:
	"""Populate defaults for newly added Single DocType fields and collapse duplicate Singles rows."""
	if not frappe.db.exists("DocType", "Branch Sync Config"):
		return

	rows = frappe.db.sql(
		"""
		SELECT `field`, `value`
		FROM `tabSingles`
		WHERE `doctype` = 'Branch Sync Config'
		"""
	)
	values_by_field: dict[str, list[Any]] = {}
	for fieldname, value in rows:
		values_by_field.setdefault(fieldname, []).append(value)

	for fieldname, dup_vals in values_by_field.items():
		if len(dup_vals) > 1:
			# Preserve the active single value read by Frappe (or first non-empty default) cleanly
			if fieldname == "last_status_cursor":
				# Keep existing operational value if only '0' vs higher was stored; prefer first row (matches get_single_value)
				keep_val = dup_vals[0] if dup_vals[0] is not None else "0"
			else:
				keep_val = dup_vals[0]
			frappe.db.sql(
				"""
				DELETE FROM `tabSingles`
				WHERE `doctype` = 'Branch Sync Config' AND `field` = %s
				""",
				(fieldname,),
			)
			frappe.db.sql(
				"""
				INSERT INTO `tabSingles` (`doctype`, `field`, `value`)
				VALUES ('Branch Sync Config', %s, %s)
				""",
				(fieldname, keep_val),
			)

	existing = set(values_by_field.keys())
	for fieldname, default_value in SYNC_CONFIG_DEFAULTS:
		if fieldname not in existing:
			frappe.db.sql(
				"""
				INSERT INTO `tabSingles` (`doctype`, `field`, `value`)
				VALUES ('Branch Sync Config', %s, %s)
				""",
				(fieldname, default_value),
			)


def seed_sync_metadata_rows() -> None:
	"""Idempotently seed config defaults, singleton locks, branch cursors/fairness, and Stage 3 lanes."""
	now = frappe.utils.now_datetime()

	_seed_branch_sync_config_defaults()

	# Singleton DLQ propagation runner lock row (id = 1)
	frappe.db.sql(
		"""
		INSERT IGNORE INTO `jk_sync_dlq_runner_lock` (`id`, `fence_version`)
		VALUES (1, 0)
		"""
	)

	# Singleton branch status cursor lock row in jk_sync_runtime_lock
	frappe.db.sql(
		"""
		INSERT IGNORE INTO `jk_sync_runtime_lock`
			(`lock_name`, `locked_by`, `claim_token`, `lease_expires_at`, `fence_version`, `updated_at`)
		VALUES ('branch_status_cursor_lock', NULL, NULL, NULL, 0, %s)
		""",
		(now,),
	)

	# Branch-scoped cursor, Stage 2 fairness row, and Stage 3 non-stock lane
	for branch_id in _collect_known_branches():
		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_branch_cursor`
				(`branch_id`, `last_seq`, `min_retained_seq`, `updated_at`)
			VALUES (%s, 0, 0, %s)
			""",
			(branch_id, now),
		)
		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_branch_fairness`
				(`branch_id`, `last_dispatched_at`, `updated_at`)
			VALUES (%s, %s, %s)
			""",
			(branch_id, EPOCH_TIMESTAMP, now),
		)
		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_stage3_group`
				(`group_key`, `lane_type`, `warehouse`, `branch_id`, `status`, `fence_version`, `last_served_at`)
			VALUES (%s, 'NON_STOCK', NULL, %s, 'IDLE', 0, %s)
			""",
			(f"S3::NON_STOCK::{branch_id}", branch_id, EPOCH_TIMESTAMP),
		)

	# Warehouse-scoped Stage 3 stock lanes (leaf warehouses only)
	if frappe.db.table_exists("Warehouse"):
		warehouses = frappe.db.sql(
			"""
			SELECT name
			FROM `tabWarehouse`
			WHERE IFNULL(is_group, 0) = 0
			ORDER BY name ASC
			"""
		)
		for (warehouse_name,) in warehouses:
			if not warehouse_name:
				continue
			frappe.db.sql(
				"""
				INSERT IGNORE INTO `jk_sync_stage3_group`
					(`group_key`, `lane_type`, `warehouse`, `branch_id`, `status`, `fence_version`, `last_served_at`)
				VALUES (%s, 'WAREHOUSE', %s, NULL, 'IDLE', 0, %s)
				""",
				(f"S3::WH::{warehouse_name}", warehouse_name, EPOCH_TIMESTAMP),
			)


def ensure_inbox_branch_seq_uniqueness() -> None:
	"""Enforce branch-scoped uniqueness on ``(branch_id, branch_seq_id)`` without breaking legacy rows.

	Each branch runs an independent MariaDB database and sequence, so identical sequence values
	across different branches are expected and valid. Within a single branch, Sync v2 ``branch_seq_id``
	values are positive and unique; legacy pre-v2 rows use ``NULL`` (allowed repeatedly in MariaDB
	UNIQUE indexes) instead of ``0``.
	"""
	if not frappe.db.table_exists("Branch Sync Inbox"):
		return
	if not frappe.db.has_column("Branch Sync Inbox", "branch_seq_id"):
		return

	# 1. Normalize column default to NULL if upgraded from DEFAULT 0
	col_rows = frappe.db.sql(
		"""
		SELECT COLUMN_DEFAULT, IS_NULLABLE
		FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE()
			AND TABLE_NAME = 'tabBranch Sync Inbox'
			AND COLUMN_NAME = 'branch_seq_id'
		LIMIT 1
		""",
		as_dict=True,
	)
	if col_rows:
		col_info = col_rows[0]
		col_default = col_info.get("COLUMN_DEFAULT")
		is_null_default = col_default is None or str(col_default).upper() == "NULL"
		if not is_null_default or col_info.get("IS_NULLABLE") != "YES":
			frappe.db.sql_ddl(
				"ALTER TABLE `tabBranch Sync Inbox` MODIFY COLUMN `branch_seq_id` BIGINT(20) DEFAULT NULL"
			)

	# 2. Convert legacy placeholder 0 values to NULL only when present
	legacy_zero_exists = frappe.db.sql(
		"SELECT 1 FROM `tabBranch Sync Inbox` WHERE `branch_seq_id` = 0 LIMIT 1"
	)
	if legacy_zero_exists:
		frappe.db.sql(
			"UPDATE `tabBranch Sync Inbox` SET `branch_seq_id` = NULL WHERE `branch_seq_id` = 0"
		)

	# 3. Ensure composite UNIQUE KEY uq_inbox_branch_seq (branch_id, branch_seq_id)
	expected_cols = ["branch_id", "branch_seq_id"]
	idx_rows = frappe.db.sql(
		"""
		SELECT COLUMN_NAME, NON_UNIQUE
		FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = DATABASE()
			AND TABLE_NAME = 'tabBranch Sync Inbox'
			AND INDEX_NAME = 'uq_inbox_branch_seq'
		ORDER BY SEQ_IN_INDEX ASC
		""",
		as_dict=True,
	)
	existing_cols = [row["COLUMN_NAME"] for row in idx_rows]
	is_unique = bool(idx_rows) and all(int(row["NON_UNIQUE"]) == 0 for row in idx_rows)
	if existing_cols == expected_cols and is_unique:
		return

	if idx_rows:
		frappe.db.sql_ddl(
			"""
			ALTER TABLE `tabBranch Sync Inbox`
				DROP INDEX `uq_inbox_branch_seq`,
				ADD UNIQUE KEY `uq_inbox_branch_seq` (`branch_id`, `branch_seq_id`)
			"""
		)
	else:
		frappe.db.sql_ddl(
			"""
			ALTER TABLE `tabBranch Sync Inbox`
				ADD UNIQUE KEY `uq_inbox_branch_seq` (`branch_id`, `branch_seq_id`)
			"""
		)


def backfill_cloud_stock_sync_status() -> None:
	"""Idempotently mark already-synced Cloud Stock Sync Log rows as ACKNOWLEDGED after column upgrade."""
	try:
		if not frappe.db.has_column("Cloud Stock Sync Log", "sync_status"):
			return
		pending_backfill = frappe.db.sql(
			"SELECT 1 FROM `tabCloud Stock Sync Log` "
			"WHERE `is_synced` = 1 AND (`sync_status` IS NULL OR `sync_status` = '' OR `sync_status` = 'PENDING') LIMIT 1"
		)
		if pending_backfill:
			frappe.db.sql(
				"UPDATE `tabCloud Stock Sync Log` "
				"SET `sync_status` = 'ACKNOWLEDGED' "
				"WHERE `is_synced` = 1 AND (`sync_status` IS NULL OR `sync_status` = '' OR `sync_status` = 'PENDING')"
			)
	except Exception:
		pass


def ensure_sync_v2_schema() -> None:
	"""Idempotently ensure all Phase 1A database objects, indexes, custom fields, and seed rows.

	Callers (Frappe patch runner, ``SiteMigration.post_schema_updates`` ``@atomic`` wrapper,
	or installation/test runners) own transaction commits. When schema objects already exist,
	this function executes zero DDL and zero commits.
	"""
	ensure_raw_tables()
	ensure_outbox_payload_column()
	ensure_inbox_branch_seq_uniqueness()
	ensure_outbox_sequence()
	ensure_doctype_indexes()
	ensure_pos_invoice_custom_field()
	seed_sync_metadata_rows()
	backfill_cloud_stock_sync_status()
