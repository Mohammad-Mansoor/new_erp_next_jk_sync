import frappe
from frappe.utils import cint
from jk_sync.sync.outbox import enqueue_event

def is_branch_server():
    config = frappe.get_single("Branch Sync Config")
    if cint(getattr(config, "is_cloud", 0)):
        return False
    return bool(config.cloud_url and config.branch_id)

def autoname_with_branch(doc, method):
    if getattr(frappe.flags, "is_syncing", False) or not is_branch_server():
        return
        
    config = frappe.get_single("Branch Sync Config")
    branch_id = config.branch_id
    if not branch_id:
        return
        
    # Generate the standard name that Frappe would have generated
    from frappe.model.naming import set_name_by_naming_series, make_autoname
    
    max_retries = 1000
    previous_raw_name = None
    
    for _ in range(max_retries):
        doc.name = None
        
        # 1. Try to set via naming_series field
        try:
            set_name_by_naming_series(doc)
        except Exception:
            pass
            
        # 2. If doc.name is still not set, fallback to the DocType's default autoname metadata
        if not doc.name:
            autoname_setting = frappe.get_meta(doc.doctype).autoname
            if autoname_setting:
                doc.name = make_autoname(autoname_setting)
                
        if not doc.name:
            return
            
        raw_name = str(doc.name)
        
        # If the generated name didn't change from the last loop, it means this is a static name 
        # (like field-based naming) and NOT a sequence. We must break to avoid infinite loops.
        if raw_name == previous_raw_name:
            break
            
        previous_raw_name = raw_name
            
        # 3. Prepend the branch_id if it's not already there
        prefix = f"{branch_id}-"
        if not str(doc.name).startswith(prefix):
            doc.name = f"{prefix}{doc.name}"
            
        # 4. Check if this prefixed name already exists in the local database
        if not frappe.db.exists(doc.doctype, doc.name):
            return  # Success! Found a unique slot.
            
    # If it exhausts 1000 retries or breaks from static names, it will just exit the loop
    # and Frappe will throw a Duplicate Name error natively if it tries to insert.

def _resolve_local_open_pos_opening_entry(doc) -> str | None:
    """Resolve the active Open POS Opening Entry matching a locally submitted POS Invoice."""
    pos_profile = (doc.get("pos_profile") or "").strip() if hasattr(doc, "get") else (getattr(doc, "pos_profile", None) or "").strip()
    company = (doc.get("company") or "").strip() if hasattr(doc, "get") else (getattr(doc, "company", None) or "").strip()
    owner = (doc.get("owner") or "").strip() if hasattr(doc, "get") else (getattr(doc, "owner", None) or "").strip()
    if not pos_profile:
        return None

    for filters in (
        {"pos_profile": pos_profile, "company": company, "user": owner, "docstatus": 1, "status": "Open"},
        {"pos_profile": pos_profile, "company": company, "docstatus": 1, "status": "Open"},
    ):
        clean_filters = {k: v for k, v in filters.items() if v is not None and v != ""}
        rows = frappe.get_all(
            "POS Opening Entry",
            filters=clean_filters,
            pluck="name",
            order_by="period_start_date desc, creation desc",
            limit=1,
            ignore_permissions=True,
        )
        if rows:
            return str(rows[0])
    return None


def on_pos_invoice_submit(doc, method):
    if getattr(frappe.flags, "is_syncing", False) or not is_branch_server():
        return
    doc_dict = doc.as_dict()
    if not (doc_dict.get("custom_pos_opening_entry") or "").strip():
        opening_name = _resolve_local_open_pos_opening_entry(doc)
        if opening_name:
            doc_dict["custom_pos_opening_entry"] = opening_name
            if frappe.db.has_column("POS Invoice", "custom_pos_opening_entry"):
                frappe.db.set_value(
                    "POS Invoice",
                    doc.name,
                    "custom_pos_opening_entry",
                    opening_name,
                    update_modified=False,
                )
    enqueue_event("POS Invoice", {"doc": doc_dict})

def on_pos_exchange_submit(doc, method):
    if getattr(frappe.flags, "is_syncing", False) or not is_branch_server():
        return
    enqueue_event("POS Exchange", {"doc": doc.as_dict()})

def on_pos_opening_submit(doc, method):
    if getattr(frappe.flags, "is_syncing", False) or not is_branch_server():
        return
    enqueue_event("POS Opening", {"doc": doc.as_dict()})

def on_pos_closing_submit(doc, method):
    if getattr(frappe.flags, "is_syncing", False) or not is_branch_server():
        return

    # Optional: Find dependencies (POS Invoices in this closing)
    depends_on = []
    # We could parse the DB for tabBranch Sync Outbox where payload like %doc.name%,
    # but for safety and simplicity, we just enqueue it. The cloud can retry if needed.
    payload = {"doc": doc.as_dict()}
    opening_ref = (doc.get("pos_opening_entry") or "").strip() if hasattr(doc, "get") else (getattr(doc, "pos_opening_entry", None) or "").strip()
    if opening_ref:
        superseded = [
            str(name).strip()
            for name in frappe.get_all(
                "POS Closing Entry",
                filters={
                    "pos_opening_entry": opening_ref,
                    "docstatus": 2,
                    "name": ["!=", doc.name],
                },
                pluck="name",
                order_by="creation asc",
                ignore_permissions=True,
            )
            if name and str(name).strip()
        ]
        amended_from = (doc.get("amended_from") or "").strip() if hasattr(doc, "get") else (getattr(doc, "amended_from", None) or "").strip()
        if amended_from and amended_from != doc.name and amended_from not in superseded:
            superseded.append(amended_from)
        if superseded:
            payload["superseded_closing_entries"] = superseded

    enqueue_event("POS Closing", payload, depends_on=depends_on)

