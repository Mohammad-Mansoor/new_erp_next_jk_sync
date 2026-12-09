import frappe
import json

@frappe.whitelist(allow_guest=True)
def get_master_updates():
    """
    Called by branch servers to fetch new Customers, Configurations, and Stock Logs.
    """
    branch_id = frappe.request.headers.get("X-Branch-ID")
    if not branch_id:
        return {"status": "FAILED", "message": "Missing Branch ID"}
        
    try:
        payload = json.loads(frappe.request.get_data())
    except Exception:
        payload = {}
        
    last_sync = payload.get("last_master_data_sync")
    if not last_sync:
        last_sync = "2000-01-01 00:00:00"

    current_sync_time = frappe.utils.now_datetime()
    safe_next_sync = current_sync_time

    # Master DocTypes in dependency order
    master_doctypes = [
        "Role", "Custom DocPerm", "Company", "Branch", "Department", "Designation", "Cost Center", 
        "Account", "Warehouse", "UOM", "Brand", "Tax Category", 
        "Item Tax Template", "Sales Taxes and Charges Template",
        "Item Group", "Customer Group", "Territory", "Mode of Payment",
        "Currency", "Price List", "Sales Person", "Loyalty Program", "Promotional Scheme", "Pricing Rule",
        "User", "Notification Settings", "Item", "Customer", "Address", "Contact", "Item Price", "POS Profile",
        "Print Format"
    ]
    
    master_data_payload = {}
    CHUNK_LIMIT = 2000
    has_more = False
    
    for dt in master_doctypes:
        if not frappe.db.exists("DocType", dt):
            continue
            
        records = frappe.get_all(
            dt, 
            filters={"modified": (">", last_sync)},
            order_by="modified asc",
            limit=CHUNK_LIMIT,
            ignore_permissions=True
        )
        
        doc_list = []
        for r in records:
            try:
                doc = frappe.get_doc(dt, r.name)
                if dt == "User":
                    # Passwords are not stored in the document directly anyway (in __Auth)
                    pass
                doc_list.append(doc.as_dict())
            except Exception as e:
                frappe.log_error(f"Error serializing {dt} {r.name}: {str(e)}", "Master Sync Expansion Error")
                
        if len(records) == CHUNK_LIMIT:
            has_more = True
            last_record_modified = records[-1].get("modified")
            if last_record_modified and last_record_modified < safe_next_sync:
                safe_next_sync = last_record_modified
                
        if doc_list:
            master_data_payload[dt] = doc_list
            
    # Fetch Rename Logs
    rename_logs = []
    try:
        rename_logs = frappe.db.sql("""
            SELECT name, reference_doctype, old_name, new_name, creation 
            FROM `tabCloud Rename Log` 
            WHERE creation > %s
            ORDER BY creation ASC
            LIMIT 5000
        """, (last_sync,), as_dict=True)
    except Exception:
        pass # Table might not exist yet
        
    # Fetch Stock Sync Logs (only mark FETCHED here; is_synced=1 waits for branch ACK)
    has_sync_status = frappe.db.has_column("Cloud Stock Sync Log", "sync_status")
    if has_sync_status:
        stock_logs = frappe.db.sql(
            """
            SELECT `name`, `item_code`, `warehouse`, `company`, `qty_change`, `reference_doctype`, `reference_name`
            FROM `tabCloud Stock Sync Log`
            WHERE `branch_id` = %s
              AND `is_synced` = 0
              AND (
                `sync_status` IN ('PENDING', 'FETCHED')
                OR `sync_status` IS NULL
                OR (`sync_status` = 'FAILED' AND COALESCE(`retry_count`, 0) < 10)
              )
            ORDER BY `name` ASC
            """,
            (branch_id,),
            as_dict=True,
        )
        for log in stock_logs:
            frappe.db.sql(
                """
                UPDATE `tabCloud Stock Sync Log`
                SET `sync_status` = 'FETCHED',
                    `last_fetched_at` = %s
                WHERE `name` = %s
                """,
                (current_sync_time, log["name"]),
            )
    else:
        stock_logs = frappe.get_all(
            "Cloud Stock Sync Log",
            filters={"branch_id": branch_id, "is_synced": 0},
            fields=["name", "item_code", "warehouse", "company", "qty_change", "reference_doctype", "reference_name"],
            ignore_permissions=True,
        )
        for log in stock_logs:
            frappe.db.set_value("Cloud Stock Sync Log", log.name, "is_synced", 1)

    _record_cloud_master_poll(
        branch_id=branch_id,
        polled_at=current_sync_time,
        branch_cursor=str(last_sync),
        next_cursor=str(safe_next_sync),
        master_count=sum(len(v) for v in master_data_payload.values()),
        stock_count=len(stock_logs),
        rename_count=len(rename_logs),
        has_more=bool(has_more),
    )

    return {
        "status": "SUCCESS",
        "has_more": has_more,
        "next_sync_timestamp": str(safe_next_sync),
        "stock_deltas": stock_logs,
        "customer_merges": [], 
        "master_data": master_data_payload,
        "rename_logs": rename_logs
    }


def _record_cloud_master_poll(
    *,
    branch_id: str,
    polled_at,
    branch_cursor: str,
    next_cursor: str,
    master_count: int,
    stock_count: int,
    rename_count: int,
    has_more: bool,
    status: str = "SUCCESS",
    error: str | None = None,
) -> None:
    """Non-blocking Cloud-side telemetry tracking each branch's last master poll."""
    try:
        if not frappe.db.sql(
            "SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'jk_sync_cloud_master_poll'"
        ):
            return
        frappe.db.sql(
            """
            INSERT INTO `jk_sync_cloud_master_poll` (
                `branch_id`, `last_poll_at`, `branch_cursor_sent`, `cloud_next_cursor`,
                `master_records_sent`, `stock_deltas_sent`, `rename_logs_sent`, `has_more`,
                `last_status`, `last_error`
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                `last_poll_at` = VALUES(`last_poll_at`),
                `branch_cursor_sent` = VALUES(`branch_cursor_sent`),
                `cloud_next_cursor` = VALUES(`cloud_next_cursor`),
                `master_records_sent` = VALUES(`master_records_sent`),
                `stock_deltas_sent` = VALUES(`stock_deltas_sent`),
                `rename_logs_sent` = VALUES(`rename_logs_sent`),
                `has_more` = VALUES(`has_more`),
                `last_status` = VALUES(`last_status`),
                `last_error` = VALUES(`last_error`)
            """,
            (
                str(branch_id)[:140],
                polled_at,
                str(branch_cursor)[:64],
                str(next_cursor)[:64],
                int(master_count),
                int(stock_count),
                int(rename_count),
                1 if has_more else 0,
                str(status)[:24],
                (str(error)[:500] if error else None),
            ),
        )
    except Exception:
        pass


def _verify_branch_hmac(branch_id: str) -> tuple[bool, str | None]:
    """Validate optional/configured Cloud Branch Master HMAC signature over raw request payload."""
    try:
        secret = frappe.get_doc("Cloud Branch Master", branch_id).get_password("api_secret")
    except Exception:
        secret = None
    if not secret:
        return True, None

    timestamp_str = frappe.request.headers.get("X-Timestamp") or ""
    signature = frappe.request.headers.get("X-Signature") or ""
    payload_bytes = frappe.request.get_data() or b""
    payload_str = payload_bytes.decode("utf-8", errors="replace")
    canonical = f"{branch_id}{timestamp_str}{payload_str}"
    import hashlib
    import hmac

    expected_sig = hmac.new(
        secret.encode("utf-8"),
        canonical.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    if not signature or not hmac.compare_digest(expected_sig, signature):
        return False, "Invalid HMAC signature"
    return True, None


@frappe.whitelist(allow_guest=True)
def ack_stock_delta():
    """Called by branch servers after attempting a Stock Delta to report true PROCESSED/FAILED outcome."""
    branch_id = frappe.request.headers.get("X-Branch-ID")
    if not branch_id:
        return {"status": "FAILED", "message": "Missing Branch ID header"}

    ok, err = _verify_branch_hmac(branch_id)
    if not ok:
        frappe.local.response["http_status_code"] = 401
        return {"status": "FAILED", "message": err or "Unauthorized"}

    try:
        payload = json.loads(frappe.request.get_data() or "{}")
    except Exception:
        payload = {}

    stock_delta_id = payload.get("stock_delta_id")
    if not stock_delta_id:
        return {"status": "FAILED", "message": "Missing stock_delta_id"}

    if not frappe.db.exists("Cloud Stock Sync Log", stock_delta_id):
        return {"status": "FAILED", "message": f"Cloud Stock Sync Log {stock_delta_id} not found"}

    row_branch = frappe.db.get_value("Cloud Stock Sync Log", stock_delta_id, "branch_id")
    if row_branch and str(row_branch) != str(branch_id):
        frappe.local.response["http_status_code"] = 403
        return {"status": "FAILED", "message": "Branch mismatch for stock_delta_id"}

    ack_status = str(payload.get("status") or "PROCESSED").upper()
    now_ts = frappe.utils.now_datetime()
    stock_entry = (str(payload.get("stock_entry"))[:140] if payload.get("stock_entry") else None)
    err_msg = payload.get("error_message")
    if err_msg:
        from jk_sync.sync.runtime_locks import redact_sensitive_text

        err_msg = redact_sensitive_text(str(err_msg), max_len=500)

    has_sync_status = frappe.db.has_column("Cloud Stock Sync Log", "sync_status")
    if ack_status == "FAILED":
        if has_sync_status:
            frappe.db.sql(
                """
                UPDATE `tabCloud Stock Sync Log`
                SET `sync_status` = 'FAILED',
                    `is_synced` = 0,
                    `branch_error` = %s,
                    `retry_count` = COALESCE(`retry_count`, 0) + 1
                WHERE `name` = %s
                """,
                (err_msg or "Branch stock delta failed", stock_delta_id),
            )
        else:
            frappe.db.set_value("Cloud Stock Sync Log", stock_delta_id, "is_synced", 0)
    else:
        if has_sync_status:
            frappe.db.sql(
                """
                UPDATE `tabCloud Stock Sync Log`
                SET `sync_status` = 'ACKNOWLEDGED',
                    `is_synced` = 1,
                    `acknowledged_at` = %s,
                    `local_stock_entry` = COALESCE(%s, `local_stock_entry`),
                    `branch_error` = NULL
                WHERE `name` = %s
                """,
                (now_ts, stock_entry, stock_delta_id),
            )
        else:
            frappe.db.set_value("Cloud Stock Sync Log", stock_delta_id, "is_synced", 1)

    frappe.db.commit()
    return {"status": "SUCCESS", "stock_delta_id": stock_delta_id, "ack_status": ack_status}


@frappe.whitelist(allow_guest=True)
def get_opening_stock_snapshot():
    """
    Whitelisted endpoint called by branch servers to fetch initial opening stock balances.
    """
    branch_id = frappe.request.headers.get("X-Branch-ID")
    if not branch_id:
        return {"status": "FAILED", "message": "Missing Branch ID header"}
        
    try:
        secret = frappe.get_doc("Cloud Branch Master", branch_id).get_password("api_secret")
    except Exception:
        secret = None
    if secret:
        timestamp_str = frappe.request.headers.get("X-Timestamp")
        signature = frappe.request.headers.get("X-Signature")
        payload_bytes = frappe.request.get_data()
        payload_str = payload_bytes.decode('utf-8')
        canonical = f"{branch_id}{timestamp_str}{payload_str}"
        import hmac, hashlib
        expected_sig = hmac.new(
            secret.encode('utf-8'),
            canonical.encode('utf-8'),
            hashlib.sha256
        ).hexdigest()
        if signature and not hmac.compare_digest(expected_sig, signature):
            frappe.local.response['http_status_code'] = 401
            return {"status": "FAILED", "message": "Invalid HMAC signature"}
            
    warehouses = []
    if frappe.db.has_column("Warehouse", "branch_id"):
        warehouses = frappe.get_all("Warehouse", filters={"branch_id": branch_id}, pluck="name")
        
    if not warehouses:
        warehouses = frappe.get_all("Warehouse", filters=[["name", "like", f"%{branch_id}%"]], pluck="name")
        
    if not warehouses:
        warehouses = frappe.get_all("Warehouse", pluck="name")
        
    if not warehouses:
        return {"status": "SUCCESS", "stock_snapshot": []}
        
    bins = frappe.db.sql("""
        SELECT item_code, warehouse, actual_qty, valuation_rate
        FROM `tabBin` 
        WHERE warehouse IN %s AND actual_qty > 0
    """, (tuple(warehouses),), as_dict=True)
    
    if frappe.db.has_column("Cloud Stock Sync Log", "sync_status"):
        frappe.db.sql("""
            UPDATE `tabCloud Stock Sync Log`
            SET `is_synced` = 1,
                `sync_status` = 'ACKNOWLEDGED',
                `acknowledged_at` = COALESCE(`acknowledged_at`, NOW())
            WHERE `branch_id` = %s AND `is_synced` = 0
        """, (branch_id,))
    else:
        frappe.db.sql("""
            UPDATE `tabCloud Stock Sync Log`
            SET is_synced = 1
            WHERE branch_id = %s AND is_synced = 0
        """, (branch_id,))
    frappe.db.commit()
    
    return {
        "status": "SUCCESS",
        "stock_snapshot": bins
    }

