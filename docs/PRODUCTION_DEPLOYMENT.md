# JK Sync Production Deployment & Operations Guide

## 1. Architecture Overview

`jk_sync` implements an offline-first, ordered, distributed synchronization pipeline from Jahan Kodak ERPNext branch installations to the central Cloud ERPNext server:

1. **Branch Side (Local)**
   - Document submission hooks (`POS Opening Entry`, `POS Invoice`, `POS Exchange`, `POS Closing Entry`, `Customer`) enqueue atomic rows in `Branch Sync Outbox` (`tabBranch Sync Outbox`) using sequential `seq_id` allocation (`jk_sync_local_outbox_seq`).
   - Outbox V2 worker (`jk_sync.sync.outbox.process_outbox`) claims bounded batches, signs payloads with HMAC-SHA256 (`X-JK-Branch`, `X-JK-Timestamp`, `X-JK-Signature`), and posts to `/api/method/jk_sync.api.receiver.receive_sync_batch`.
   - Status Feedback poller (`jk_sync.sync.outbox.scheduled_poll_status_feedback`) polls `/api/method/jk_sync.api.receiver.get_branch_status_updates` using incremental cursor tracking (`Branch Sync Config.last_status_cursor`).

2. **Cloud Side (Central)**
   - **Stage 1 (`receive_sync_batch`)**: Validates HMAC auth & sequence invariants, writes idempotently into `Branch Sync Inbox`, registers dependencies (`jk_sync_dependency`), allocates Stage 3 groups (`jk_sync_stage3_group`), emits `RECEIVED` status feed (`jk_sync_status_change`), and commits cleanly before enqueuing Stage 2 on `jk_sync_stage2`.
   - **Stage 2 (`jk_sync.sync.stage2_worker`)**: Claims eligible `RECEIVED`/`RETRY_WAIT` events fairly by branch, verifies dependency readiness, executes business pre-processing / Customer / Opening Entry handling (`stage2_processor.py`), transitions events to `STAGE2_DONE`, satisfies anchors in `jk_sync_dependency`, and triggers `jk_sync_stage3`.
   - **Stage 3 (`jk_sync.sync.stage3_worker`)**: Acquires single-writer group locks (`jk_sync_stage3_group`) on FIFO/group keys (`S3::NON_STOCK::<branch>`, `S3::POS_OPENING::<opening_entry>`), processes invoices/closings (`stage3_processor.py`), creates Consolidated Sales Invoices / GL / SLE entries, and marks events `PROCESSED` atomically with `PROCESSED` status feed output.

---

## 2. Feature Flags (`Branch Sync Config`)

| Setting | Branch Node | Cloud Node | Notes |
| --- | --- | --- | --- |
| `is_cloud` | `0` | `1` | Strictly separates branch outbox/poller paths from Cloud Stage 1–3 receiver paths |
| `sync_v2_enabled` | `1` | `1` | Enables Outbox V2 (`receive_sync_batch`) + Stage 2/3 pipeline + status feed; legacy `receive_sync_event` returns HTTP 410 |
| `batch_size` | `50`–`100` | N/A | Bounded claim size per cycle |
| `branch_id` | e.g. `BR01` | `CLOUD` / N/A | Must match branch credentials |
| `cloud_url` | `https://cloud.example.com` | N/A | Branch target base URL |
| `api_secret` | `<branch-hmac-secret>` | `<per-branch mapping>` | Never exported in CSV/XLSX or logged in plaintext |

> **Important**: `jk_sync` honors Frappe's scheduler only when `System Settings.enable_scheduler = 1`.

---

## 3. Queue Topology & Worker Configuration

### `sites/common_site_config.json`
Define timeout envelopes for dedicated sync queues so Frappe's `frappe.enqueue()` validates queue names and RQ timeouts cleanly:

```json
{
  "workers": {
    "jk_sync_stage2": { "timeout": 180 },
    "jk_sync_stage3": { "timeout": 240 }
  }
}
```

### Dedicated RQ Workers (`Procfile` / Supervisor / Systemd)
Never co-mingle long-running general ERPNext jobs (`default`, `short`, `long`) with Cloud sync queues.

Recommended worker allocation (Cloud):
- **General Worker**: `bench worker --queue default,short,long`
- **Stage 2 Workers (2–4 processes)**: `bench worker --queue jk_sync_stage2`
- **Stage 3 Workers (2–4 processes)**: `bench worker --queue jk_sync_stage3`

Example Supervisor snippet (`/etc/supervisor/conf.d/frappe-jk-sync.conf`):
```ini
[program:frappe-bench-worker-jk-sync-stage2]
command=/home/frappe/frappe-bench/env/bin/python -m frappe.utils.bench_helper frappe worker --queue jk_sync_stage2
directory=/home/frappe/frappe-bench/sites
user=frappe
numprocs=2
process_name=%(program_name)s-%(process_num)d
autostart=true
autorestart=true
stopwaitsecs=180
stdout_logfile=/home/frappe/frappe-bench/logs/worker_jk_sync_stage2.log
stderr_logfile=/home/frappe/frappe-bench/logs/worker_jk_sync_stage2.error.log

[program:frappe-bench-worker-jk-sync-stage3]
command=/home/frappe/frappe-bench/env/bin/python -m frappe.utils.bench_helper frappe worker --queue jk_sync_stage3
directory=/home/frappe/frappe-bench/sites
user=frappe
numprocs=2
process_name=%(program_name)s-%(process_num)d
autostart=true
autorestart=true
stopwaitsecs=240
stdout_logfile=/home/frappe/frappe-bench/logs/worker_jk_sync_stage3.log
stderr_logfile=/home/frappe/frappe-bench/logs/worker_jk_sync_stage3.error.log
```

Example Systemd template (`jk-sync-worker@.service`):
```ini
[Unit]
Description=Frappe JK Sync Worker (%i)
After=network.target mariadb.service redis.service

[Service]
Type=simple
User=frappe
WorkingDirectory=/home/frappe/frappe-bench/sites
ExecStart=/home/frappe/frappe-bench/env/bin/bench --site all worker --queue %i
Restart=always
RestartSec=5
TimeoutStopSec=240

[Install]
WantedBy=multi-user.target
```

---

## 4. Scheduler Cron Wiring (`hooks.py`)

Every minute (`* * * * *`):
- `jk_sync.sync.outbox.process_outbox` — Protected by a fenced runtime lease (`outbox_v2_scheduler` in `jk_sync_runtime_lock`) so overlapping cron runs do not pile up while intentional multi-worker parallel runs (`bypass_scheduler_lock=True`) run independently.
- `jk_sync.sync.outbox.scheduled_poll_status_feedback` — Branch cursor poll updating local `Branch Sync Outbox` status monotonically.
- `jk_sync.sync.stage2_worker.scheduled_stage2_fallback` — Recovers missed RQ dispatches, expired Stage 2 leases, and Redis outages via queue dispatch or bounded inline execution.
- `jk_sync.sync.stage3_worker.scheduled_stage3_fallback` — Recovers missed RQ dispatches, expired Stage 3 leases, and Redis outages via queue dispatch or bounded inline execution.

Every 5 minutes (`*/5 * * * *`):
- `jk_sync.sync.monitoring.scheduled_health_check` — Evaluates queue depth, pending/dead-letter backlogs, lease recovery rates, and oldest pending event age with cooldown-throttled alerts.

---

## 5. Pre-Deployment Verification & Cutover Checklist

1. Run schema migration on Cloud & Branch:
   `bench --site <site> migrate`
2. Verify `jk_sync` raw tables exist (`SHOW TABLES LIKE 'jk_sync_%'`) including `jk_sync_runtime_lock`, `jk_sync_status_change`, and `jk_sync_branch_cursor`.
3. Verify `Branch Sync Outbox` V1 -> V2 safe cutover:
   - Before flipping `sync_v2_enabled = 1` on a Branch, wait for any in-flight V1 `PROCESSING` rows or allow `recover_legacy_processing_outbox_rows()` to transition expired V1 leases (`outbox_v1_active` runtime lease prevents premature takeover while V1 is still active).
4. Start dedicated `jk_sync_stage2` and `jk_sync_stage3` workers before enabling `sync_v2_enabled = 1`.
5. Validate Cloud health & queue connectivity:
   `bench --site <site> execute jk_sync.sync.monitoring.get_sync_health_summary`

---

## 6. Canary Rollout & Rollback Procedure

### Canary Rollout
1. Deploy updated code and run `bench --site <site> migrate` on Cloud first (keep `sync_v2_enabled = 1` or enable on Cloud).
2. Enable `sync_v2_enabled = 1` on a single pilot branch (`BR01`).
3. Submit 1 test `POS Opening Entry`, 1 `POS Invoice`, and 1 `POS Closing Entry`.
4. Confirm Cloud `Branch Sync Inbox` reaches `PROCESSED` with Consolidated Sales Invoice created, and Branch `Branch Sync Outbox` reflects `PROCESSED` via status feedback within 1–2 poll cycles.
5. Roll out remaining branches sequentially while monitoring `get_sync_health_summary()`.

### Safe Rollback
1. If an unexpected regression occurs during cutover:
   - Set `sync_v2_enabled = 0` on affected branch(es) (`Branch Sync Config`).
   - Wait 60s for active HTTP batches and Stage 2/3 leases to drain cleanly.
   - Check `jk_sync_stage2_worker_lease`, `jk_sync_stage3_group`, and `jk_sync_runtime_lock` for active leases.
   - Never truncate or delete `tabBranch Sync Outbox`, `tabBranch Sync Inbox`, `jk_sync_dependency`, or reset `seq_id` sequences (`jk_sync_local_outbox_seq`).

---

## 7. Operational Runbook & Troubleshooting

- **Stuck `RETRY_WAIT` / `DEPENDENCY_WAIT` / `DEAD_LETTER`**:
  - Inspect `error_category`, `last_error_summary`, and `error_history` in the `Branch Sync Inbox` / `Branch Sync Outbox` form view.
  - Export diagnostics safely via **Export CSV** / **Export XLSX** (formula-injection protected, secrets redacted).
  - Resolve the underlying issue (e.g., missing Item, Price List, Customer, or dependency parent event), then use **Bulk Retry** (requires `System Manager` role and mandatory reason; preserves `seq_id`, `event_id`, and dependency links).
- **Redis Down / RQ Delayed**:
  - Stage 1 commits `Branch Sync Inbox` durably before touching Redis. When Redis returns or during the next minute's cron tick, `scheduled_stage2_fallback` and `scheduled_stage3_fallback` automatically resume backlog drain.
- **Health Monitoring**:
  - Call `jk_sync.sync.monitoring.get_sync_health_summary()` via bench execute or check Error Log entries tagged `[JK Sync Health Alert]`.

---

## 8. Monitoring Dashboards, Heartbeat Architecture & Automated Role Config

### Desk Monitoring Dashboards & APIs
- **Cloud Operations Dashboard**: `/app/jk-cloud-sync-monitor` (`jk_sync.sync.dashboard_api.get_cloud_dashboard_data`)
  - Tracks every registered Cloud worker (`jk_sync_stage2`, `jk_sync_stage3`, fallback & RQ workers), online/offline state, busy/idle/stuck status, heartbeat age, uptime, current job/event, avg/p50/max processing duration, Stage 1/2/3 queues, per-branch cursors/backlogs, historical chart series, and redacted Inbox drill-down (`get_sync_event_detail`).
- **Branch Operations Dashboard**: `/app/jk-branch-sync-monitor` (`jk_sync.sync.dashboard_api.get_branch_dashboard_data`)
  - Tracks Outbox Sender, Status Poller, Frappe Scheduler, Redis/MariaDB latency, Outbox status counts, error-category/DocType breakdowns, historical delivery trends, and redacted Outbox drill-down.

### Worker Heartbeat & Historical Metrics Architecture
- **Live Liveness (`Redis` + `MariaDB` `jk_sync_worker_heartbeat`)**:
  - `WorkerHeartbeatSession` (`jk_sync/sync/heartbeat.py`) pulses fast state updates to Redis (`jk_sync:hb:<worker_id>`) every `heartbeat_interval_seconds` (default `5s`) without holding DB transaction locks, and persists durable snapshots cleanly in `jk_sync_worker_heartbeat`.
  - Minute cron `jk_sync.sync.heartbeat.collect_monitoring_snapshot` samples live RQ workers and backlog gauges into `jk_sync_metrics_bucket` (pruned according to `Branch Sync Config.metrics_retention_days`, default `90`).
- **Health Evaluation Rules**:
  - `IDLE` workers with active heartbeats, healthy Redis/MariaDB, and non-stalled queues classify cleanly as `ONLINE` + `HEALTHY`.
  - Heartbeat age > `heartbeat_timeout_seconds` (default `45s`) -> `OFFLINE` / `UNHEALTHY`; active job > `long_running_job_threshold_seconds` (default `300s`) -> `STUCK` / `CRITICAL`; idle worker while queue backlog ages past timeout -> `UNABLE_TO_CONSUME_QUEUE` / `CRITICAL`.

### Role-Based Process Config Reconciliation (`bench jk-sync`)
- `bench --site <site> migrate` (and `bench --site <site> jk-sync sync-workers [--role cloud|branch]`) runs `jk_sync.sync.deployment.reconcile_process_config`:
  - **Automatically** reconciles `sites/common_site_config.json` (`workers`, `gunicorn_workers`) and `Procfile` based on `Branch Sync Config.is_cloud` (`1` = Cloud adds `jk_sync_stage2`/`jk_sync_stage3`; `0` = Branch strips them).
  - **Audits** `config/supervisor.conf` via `inspect_supervisor_drift` / `check_supervisor_drift` and emits exact host-root commands when `supervisor_sync_required = true`:
    ```bash
    sudo bench setup supervisor --user frappe --yes
    sudo supervisorctl reread
    sudo supervisorctl update
    sudo supervisorctl restart frappe-bench-workers: frappe-bench-web:
    ```
  - Verify live node health anytime via CLI:
    ```bash
    bench --site <site> jk-sync worker-health
    ```

