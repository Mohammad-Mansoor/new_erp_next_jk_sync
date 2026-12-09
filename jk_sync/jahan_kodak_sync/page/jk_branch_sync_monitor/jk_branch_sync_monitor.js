// Copyright (c) 2026, Jahan Kodak and contributors
// Local Branch Synchronization Operations Dashboard (`jk-branch-sync-monitor`).

frappe.pages['jk-branch-sync-monitor'].on_page_load = function (wrapper) {
	const page = frappe.ui.make_app_page({
		parent: wrapper,
		title: __('Branch Sync Monitor'),
		single_column: true,
	});

	const esc = (v) => frappe.utils.escape_html(v == null ? '' : String(v));
	const fmtDur = (sec) => {
		if (sec == null) return '—';
		const s = Number(sec);
		if (s < 60) return `${s}s`;
		if (s < 3600) return `${Math.floor(s / 60)}m ${s % 60}s`;
		return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
	};
	const pillClass = (st) => {
		if (['HEALTHY', 'ONLINE', 'PROCESSED', 'SUCCESS', 'OK'].includes(st)) return 'jk-pill jk-pill-green';
		if (['DEGRADED', 'STALE', 'BUSY', 'RETRY_SEND', 'RETRYABLE_FAILED', 'BLOCKED_CLOUD'].includes(st))
			return 'jk-pill jk-pill-yellow';
		if (['CRITICAL', 'UNHEALTHY', 'OFFLINE', 'STUCK', 'DEAD_LETTER_CLOUD', 'PERMANENT_FAILED', 'ERROR'].includes(st))
			return 'jk-pill jk-pill-red';
		if (['PENDING', 'SENDING', 'SENT_AWAITING_PROCESSING', 'IDLE'].includes(st))
			return 'jk-pill jk-pill-blue';
		return 'jk-pill jk-pill-grey';
	};

	const state = {
		filters: {
			time_range: '24h',
			source_doctype: '',
			event_type: '',
			status: '',
			error_category: '',
			search: '',
			page: 1,
			page_size: 25,
		},
		autoRefresh: true,
		timer: null,
	};

	const $root = $('<div class="jk-sync-dash"></div>').appendTo(page.main);
	const $banner = $('<div></div>').appendTo($root);
	const $alerts = $('<div></div>').appendTo($root);
	const $filters = $('<div class="jk-filters-bar"></div>').appendTo($root);
	const $kpis = $('<div class="jk-kpi-grid"></div>').appendTo($root);
	const $charts = $('<div class="jk-charts-grid"></div>').appendTo($root);
	const $workers = $('<div class="jk-section-card"></div>').appendTo($root);
	const $doctypes = $('<div class="jk-section-card"></div>').appendTo($root);
	const $events = $('<div class="jk-section-card"></div>').appendTo($root);

	page.set_primary_action(__('Refresh'), () => loadData(), 'refresh');
	page.add_inner_button(__('Branch Sync Outbox'), () => frappe.set_route('List', 'Branch Sync Outbox'));
	page.add_inner_button(__('Branch Master Monitor'), () => frappe.set_route('jk-branch-master-monitor'));
	page.add_inner_button(__('Hardware Monitor'), () => frappe.set_route('jk-server-hardware-monitor'));
	page.add_inner_button(__('Auto-Refresh: ON'), function () {
		state.autoRefresh = !state.autoRefresh;
		$(this).text(state.autoRefresh ? __('Auto-Refresh: ON') : __('Auto-Refresh: OFF'));
	});

	function buildFiltersUI(opts) {
		$filters.empty();
		const addSelect = (key, label, values) => {
			const $wrap = $(`<div><label class="text-muted small mb-1">${esc(label)}</label><select class="form-control input-xs"></select></div>`);
			const $sel = $wrap.find('select');
			$sel.append(`<option value="">${__('All')}</option>`);
			(values || []).forEach((v) => {
				const selected = state.filters[key] === v ? 'selected' : '';
				$sel.append(`<option value="${esc(v)}" ${selected}>${esc(v)}</option>`);
			});
			$sel.on('change', () => {
				state.filters[key] = $sel.val() || '';
				state.filters.page = 1;
				loadData();
			});
			$filters.append($wrap);
		};

		const $trWrap = $(`<div><label class="text-muted small mb-1">${__('Time Range')}</label><select class="form-control input-xs"></select></div>`);
		[
			['15m', __('Last 15 min')],
			['1h', __('Last 1 hour')],
			['24h', __('Last 24 hours')],
			['7d', __('Last 7 days')],
			['all', __('All Time')],
		].forEach(([val, lbl]) => {
			const sel = state.filters.time_range === val ? 'selected' : '';
			$trWrap.find('select').append(`<option value="${val}" ${sel}>${esc(lbl)}</option>`);
		});
		$trWrap.find('select').on('change', function () {
			state.filters.time_range = $(this).val();
			state.filters.page = 1;
			loadData();
		});
		$filters.append($trWrap);

		addSelect('source_doctype', __('DocType'), opts.doctypes);
		addSelect('status', __('Status'), opts.statuses);
		addSelect('event_type', __('Event Type'), opts.event_types);
		addSelect('error_category', __('Error Category'), opts.error_categories);

		const $searchWrap = $(
			`<div><label class="text-muted small mb-1">${__('Search')}</label><input type="text" class="form-control input-xs" placeholder="${esc(__('Event ID / Doc / Error'))}" value="${esc(state.filters.search)}"></div>`
		);
		$searchWrap.find('input').on('keydown', (e) => {
			if (e.key === 'Enter') {
				state.filters.search = $(e.target).val() || '';
				state.filters.page = 1;
				loadData();
			}
		});
		$filters.append($searchWrap);
	}

	function renderBanner(data) {
		const oh = data.overall_health || { status: 'UNKNOWN', reasons: [] };
		const infra = data.infrastructure || {};
		const drift = infra.supervisor_drift || {};
		const lw = data.local_workers || {};
		const os = lw.outbox_sender || {};
		const sp = lw.status_poller || {};

		const badges = [
			`<span class="${pillClass(oh.status)}">${esc(oh.status)}</span>`,
			`<span class="${pillClass(data.sync_v2_enabled ? 'OK' : 'UNKNOWN')}">Sync V2: ${data.sync_v2_enabled ? 'Enabled' : 'Disabled'}</span>`,
			`<span class="${pillClass(infra.scheduler_enabled ? 'OK' : 'OFFLINE')}">Scheduler: ${infra.scheduler_enabled ? 'ON' : 'OFF'}</span>`,
			`<span class="${pillClass(infra.redis_ok ? 'OK' : 'ERROR')}">Redis: ${infra.redis_ok ? 'OK (' + (infra.redis_latency_ms || 0) + 'ms)' : 'DOWN'}</span>`,
			`<span class="${pillClass(infra.db_ok ? 'OK' : 'ERROR')}">MariaDB: ${infra.db_ok ? 'OK (' + (infra.db_latency_ms || 0) + 'ms)' : 'DOWN'}</span>`,
			`<span class="${pillClass(os.online_status)}">Outbox Sender: ${esc(os.status)}</span>`,
			`<span class="${pillClass(sp.online_status)}">Status Poller: ${esc(sp.status)} (Cursor #${esc(sp.last_cursor)})</span>`,
			`<span class="${pillClass(drift.in_sync || drift.supervisor_conf_present === false ? 'OK' : 'DEGRADED')}">Worker Config: ${drift.supervisor_conf_present === false ? 'Local (No Supervisor)' : (drift.in_sync ? 'In Sync' : 'Drift')}</span>`,
		].join(' ');

		$banner.html(`
			<div class="jk-health-banner status-${esc(oh.status)}">
				<div>
					<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
						<strong style="font-size:15px;">${__('Branch')} ${esc(data.branch_id || '—')}:</strong>
						${badges}
					</div>
					<div class="text-muted small mt-1">${(oh.reasons || []).map(esc).join(' • ')}</div>
				</div>
				<div class="text-muted small">${__('Last Cloud Comm')}: ${esc(lw.last_cloud_comm_at || '—')} • ${__('Checked')}: ${esc(data.checked_at)}</div>
			</div>
		`);

		$alerts.empty();
		(data.alerts || []).forEach((a) => {
			$alerts.append(`<div class="alert alert-${esc(a.level)} py-2 px-3 mb-2"><strong>${esc(a.title)}:</strong> ${esc(a.message)}</div>`);
		});
	}

	function renderKPIs(data) {
		const oh = data.outbox_health || {};
		const lw = data.local_workers || {};
		const os = lw.outbox_sender || {};
		const sp = lw.status_poller || {};
		const oldest = oh.oldest_pending;

		const cards = [
			[__('Pending / Sending'), `${oh.pending || 0} / ${oh.sending || 0}`, oldest ? `Oldest: ${fmtDur(oldest.age_seconds)} (#${oldest.seq_id})` : __('Queue Clear')],
			[__('Retry-Send'), oh.retry_send || 0, `Net Errors: ${lw.network_errors || 0} | Auth: ${lw.auth_errors || 0}`],
			[__('Sent Awaiting Cloud'), oh.sent_awaiting || 0, `Last Batch: ${os.last_success_at || '—'}`],
			[__('Blocked / DLQ / Perm Fail'), `${oh.blocked_cloud || 0} / ${oh.dead_letter_cloud || 0} / ${oh.permanent_failed || 0}`, `Expired Leases: ${oh.expired_leases || 0}`],
			[__('Processed (Window / Total)'), `${oh.processed || 0} / ${oh.live_processed_total || 0}`, `Batch Size: ${os.current_batch_size || '—'}`],
			[__('Status Poll'), sp.last_poll_at || '—', `Cursor: #${sp.last_cursor || 0} | Uptime: ${fmtDur(sp.uptime_seconds)}`],
		];

		$kpis.html(
			cards
				.map(
					([lbl, val, sub]) => `
					<div class="jk-kpi-card">
						<div class="jk-kpi-label">${esc(lbl)}</div>
						<div class="jk-kpi-value">${esc(val)}</div>
						<div class="jk-kpi-sub">${esc(sub)}</div>
					</div>`
				)
				.join('')
		);
	}

	function renderCharts(data) {
		$charts.empty();
		const charts = data.charts || { labels: [], points: [] };
		const pts = charts.points || [];
		const ec = data.error_categories || [];

		const $c1 = $('<div class="jk-section-card"><div class="jk-section-title"><span></span></div><div class="jk-chart-slot"></div></div>');
		$c1.find('.jk-section-title span').text(__('Outbox Delivery & Backlog Trend'));
		const $c2 = $('<div class="jk-section-card"><div class="jk-section-title"><span></span></div><div class="jk-chart-slot"></div></div>');
		$c2.find('.jk-section-title span').text(__('Error Category Breakdown'));
		$charts.append($c1, $c2);

		if (pts.length && window.frappe && frappe.Chart) {
			new frappe.Chart($c1.find('.jk-chart-slot')[0], {
				type: 'line',
				height: 220,
				data: {
					labels: charts.labels,
					datasets: [
						{ name: __('Sent/Processed'), values: pts.map((x) => (x.accepted || 0) + (x.processed || 0)) },
						{ name: __('Retry Send'), values: pts.map((x) => x.retried || 0) },
						{ name: __('Failed/DLQ'), values: pts.map((x) => (x.failed || 0) + (x.dead_letter || 0)) },
						{ name: __('Pending Backlog'), values: pts.map((x) => x.outbox_backlog || 0) },
					],
				},
				colors: ['#2e7d32', '#ed6c02', '#d32f2f', '#1976d2'],
			});
		} else {
			$c1.find('.jk-chart-slot').html(`<p class="text-muted small py-4 text-center">${__('No metric buckets recorded in selected time range yet.')}</p>`);
		}

		if (ec.length && window.frappe && frappe.Chart) {
			new frappe.Chart($c2.find('.jk-chart-slot')[0], {
				type: 'bar',
				height: 220,
				data: {
					labels: ec.map((x) => x.error_category || 'NONE'),
					datasets: [{ name: __('Events'), values: ec.map((x) => x.count || x.cnt || 0) }],
				},
				colors: ['#e65100'],
			});
		} else {
			$c2.find('.jk-chart-slot').html(`<p class="text-muted small py-4 text-center">${__('No Outbox error categories recorded in this range.')}</p>`);
		}
	}

	function renderWorkers(data) {
		const items = (data.local_workers || {}).items || [];
		const rowsHtml = items.length
			? items
					.map(
						(w) => `
						<tr>
							<td class="jk-mono">${esc(w.worker_name || w.worker_id)} (${esc(w.worker_type)})</td>
							<td>${esc(w.queue_name)}</td>
							<td><span class="${pillClass(w.online_status)}">${esc(w.online_status)}</span> <span class="${pillClass(w.health_status)}">${esc(w.health_status)}</span>${w.activity_status && w.activity_status !== w.online_status ? ` <span class="${pillClass(w.activity_status)}">${esc(w.activity_status)}</span>` : ''}</td>
							<td>${esc(w.last_heartbeat_at || '—')} (${fmtDur(w.heartbeat_age_seconds)})</td>
							<td>${fmtDur(w.uptime_seconds)}</td>
							<td class="jk-mono">${esc(w.current_event_id || w.current_job_id || '—')}</td>
							<td>${esc(w.success_count)} / ${esc(w.failure_count)}</td>
							<td class="text-danger">${esc(w.last_error || (w.issues || []).join(', ') || '—')}</td>
						</tr>`
					)
					.join('')
			: `<tr><td colspan="8" class="text-center text-muted py-3">${__('No local branch worker heartbeats recorded yet.')}</td></tr>`;

		$workers.html(`
			<div class="jk-section-title"><span>${__('Local Worker Health')} (${items.length})</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr>
						<th>${__('Worker')}</th><th>${__('Queue')}</th><th>${__('Status')}</th>
						<th>${__('Last Heartbeat')}</th><th>${__('Uptime')}</th><th>${__('Current Job')}</th>
						<th>${__('OK / Fail')}</th><th>${__('Last Error')}</th>
					</tr></thead>
					<tbody>${rowsHtml}</tbody>
				</table>
			</div>
		`);
	}

	function renderDoctypes(data) {
		const items = data.by_doctype || [];
		const rowsHtml = items.length
			? items
					.map(
						(d) => `
						<tr>
							<td><strong>${esc(d.source_doctype)}</strong></td>
							<td>${esc(d.total)}</td>
							<td>${esc(d.local_queue)}</td>
							<td>${esc(d.awaiting_cloud)}</td>
							<td>${esc(d.action_required)}</td>
							<td>${esc(d.processed)}</td>
						</tr>`
					)
					.join('')
			: `<tr><td colspan="6" class="text-center text-muted py-3">${__('No Outbox records in selected time range.')}</td></tr>`;

		$doctypes.html(`
			<div class="jk-section-title"><span>${__('Outbox Breakdown by DocType')}</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr>
						<th>${__('Source DocType')}</th><th>${__('Total')}</th><th>${__('Local Pending/Retry')}</th>
						<th>${__('Sent Awaiting Cloud')}</th><th>${__('Blocked / DLQ / Failed')}</th><th>${__('Processed')}</th>
					</tr></thead>
					<tbody>${rowsHtml}</tbody>
				</table>
			</div>
		`);
	}

	function showDetailModal(name) {
		frappe.call({
			method: 'jk_sync.sync.dashboard_api.get_sync_event_detail',
			args: { doctype: 'Branch Sync Outbox', name },
			callback(r) {
				const d = r.message || {};
				const html = Object.keys(d)
					.map((k) => `<tr><th style="width:200px;">${esc(k)}</th><td class="jk-mono" style="white-space:pre-wrap;">${esc(d[k] == null ? '—' : d[k])}</td></tr>`)
					.join('');
				const dlg = new frappe.ui.Dialog({
					title: `${__('Outbox Event')}: ${esc(name)}`,
					size: 'large',
					fields: [{ fieldtype: 'HTML', options: `<div class="jk-table-wrap"><table class="table table-bordered">${html}</table></div>` }],
					primary_action_label: __('Open Document'),
					primary_action: () => {
						dlg.hide();
						frappe.set_route('Form', 'Branch Sync Outbox', name);
					},
				});
				dlg.show();
			},
		});
	}

	function renderEvents(data) {
		const ev = data.events || { total: 0, page: 1, total_pages: 1, items: [] };
		const rowsHtml = (ev.items || []).length
			? ev.items
					.map(
						(row) => `
						<tr>
							<td><a href="#" class="jk-open-detail" data-name="${esc(row.name)}">#${esc(row.seq_id)}</a><div class="jk-mono text-muted">${esc(row.event_id)}</div></td>
							<td>${esc(row.event_type)}<div class="small text-muted">${esc(row.source_doctype)}: ${esc(row.source_docname)}</div></td>
							<td><span class="${pillClass(row.status)}">${esc(row.status)}</span> <span class="small text-muted">${esc(row.cloud_status || '')}</span></td>
							<td>${esc(row.error_category || '—')}<div class="small text-danger">${esc(row.last_error_summary || '')}</div></td>
							<td>${esc(row.retry_count)}</td>
							<td class="jk-mono">${esc(row.cloud_docname || row.consolidated_sales_invoice || '—')}</td>
							<td>${esc(row.creation)}</td>
							<td>
								<button class="btn btn-xs btn-default jk-open-detail" data-name="${esc(row.name)}">${__('Inspect')}</button>
								${['RETRY_SEND', 'RETRYABLE_FAILED', 'PERMANENT_FAILED'].includes(row.status) ? `<button class="btn btn-xs btn-warning jk-retry-btn" data-name="${esc(row.name)}">${__('Retry')}</button>` : ''}
							</td>
						</tr>`
					)
					.join('')
			: `<tr><td colspan="8" class="text-center text-muted py-3">${__('No Outbox events match current filters.')}</td></tr>`;

		$events.html(`
			<div class="jk-section-title"><span>${__('Outbox Records Drill-Down')} (${ev.total})</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr>
						<th>${__('Seq / Event ID')}</th><th>${__('Type / Source Doc')}</th><th>${__('Local / Cloud Status')}</th>
						<th>${__('Error Details')}</th><th>${__('Retries')}</th><th>${__('Cloud Doc')}</th>
						<th>${__('Created')}</th><th>${__('Actions')}</th>
					</tr></thead>
					<tbody>${rowsHtml}</tbody>
				</table>
			</div>
			<div class="jk-pager">
				<span>${__('Page')} ${ev.page} / ${ev.total_pages} (${ev.total} ${__('records')})</span>
				<div>
					<button class="btn btn-xs btn-default jk-prev" ${ev.page <= 1 ? 'disabled' : ''}>${__('Prev')}</button>
					<button class="btn btn-xs btn-default jk-next" ${ev.page >= ev.total_pages ? 'disabled' : ''}>${__('Next')}</button>
				</div>
			</div>
		`);

		$events.find('.jk-open-detail').on('click', function (e) {
			e.preventDefault();
			showDetailModal($(this).data('name'));
		});
		$events.find('.jk-retry-btn').on('click', function () {
			const name = $(this).data('name');
			frappe.prompt(
				[{ fieldtype: 'Small Text', fieldname: 'reason', label: __('Retry Reason'), reqd: 1, default: 'Manual retry from Branch Monitor' }],
				(vals) => {
					frappe.call({
						method: 'jk_sync.sync.retry_ops.bulk_retry_outbox_events',
						args: { names: JSON.stringify([name]), reason: vals.reason, allow_dead_letter: 0, allow_blocked: 0 },
						callback: () => loadData(),
					});
				},
				__('Retry Outbox Event'),
				__('Execute Retry')
			);
		});
		$events.find('.jk-prev').on('click', () => {
			if (state.filters.page > 1) {
				state.filters.page -= 1;
				loadData();
			}
		});
		$events.find('.jk-next').on('click', () => {
			if (state.filters.page < ev.total_pages) {
				state.filters.page += 1;
				loadData();
			}
		});
	}

	let filtersInitialized = false;
	function loadData() {
		frappe.call({
			method: 'jk_sync.sync.dashboard_api.get_branch_dashboard_data',
			args: { filters: JSON.stringify(state.filters) },
			callback(r) {
				const data = r.message;
				if (!data) return;
				if (!filtersInitialized) {
					buildFiltersUI(data.filter_options || {});
					filtersInitialized = true;
				}
				renderBanner(data);
				renderKPIs(data);
				renderCharts(data);
				renderWorkers(data);
				renderDoctypes(data);
				renderEvents(data);
			},
		});
	}

	loadData();
	state.timer = setInterval(() => {
		if (state.autoRefresh && !document.hidden && frappe.get_route_str() === 'jk-branch-sync-monitor') {
			loadData();
		}
	}, 10000);
	$(wrapper).on('remove', () => clearInterval(state.timer));
};
