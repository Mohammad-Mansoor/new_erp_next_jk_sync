import frappe

def handle_pos_exchange(payload):
    """
    Handles a synced POS Exchange event.
    For simplicity, assume POS Exchange just submits a document, or multiple documents if it's a composite payload.
    """
    doc_dict = payload.get("doc")
    if not doc_dict:
        frappe.throw("Payload missing 'doc' key for POS Exchange.")
        
    # Usually, a POS return is just a POS Invoice with is_return=1.
    # We resolve the canonical customer just like POS Invoice.
    from jk_sync.handlers.pos_invoice import resolve_canonical_customer
    resolve_canonical_customer(doc_dict)
    
    doc_dict.pop("modified", None)
    
    doc = frappe.get_doc(doc_dict)
    if doc.doctype == "POS Invoice":
        from jk_sync.sync.validators import validate_pos_single_warehouse
        validate_pos_single_warehouse(doc, is_synced=True)
    doc.flags.ignore_validate = True
    doc.run_before_save_methods = lambda *args, **kwargs: None
    doc.insert(set_name=doc.name, set_child_names=False, ignore_permissions=True)
    doc.submit()
