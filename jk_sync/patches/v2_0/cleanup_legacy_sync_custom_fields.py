"""Pre-model-sync patch to promote legacy sync Custom Fields to native DocFields safely.

Removes ONLY the Custom Field metadata rows and the obsolete Branch Sync Inbox
field_order Property Setter before Frappe syncs the updated DocType JSONs.
Physical database columns and all existing row values in ``depends_on``,
``locked_at``, and ``claim_token`` are left completely intact and adopted
natively during model sync.
"""

from __future__ import annotations

import frappe

from jk_sync.db.schema import (
	LEGACY_MIGRATED_CUSTOM_FIELDS,
	LEGACY_MIGRATED_PROPERTY_SETTERS,
)


def execute() -> None:
	if frappe.db.table_exists("Custom Field") and LEGACY_MIGRATED_CUSTOM_FIELDS:
		frappe.db.sql(
			"""
			DELETE FROM `tabCustom Field`
			WHERE `name` IN %s
			""",
			(LEGACY_MIGRATED_CUSTOM_FIELDS,),
		)

	if frappe.db.table_exists("Property Setter") and LEGACY_MIGRATED_PROPERTY_SETTERS:
		frappe.db.sql(
			"""
			DELETE FROM `tabProperty Setter`
			WHERE `name` IN %s
			""",
			(LEGACY_MIGRATED_PROPERTY_SETTERS,),
		)

	frappe.clear_cache(doctype="Branch Sync Outbox")
	frappe.clear_cache(doctype="Branch Sync Inbox")
