// Copyright (c) 2026, Jahan Kodak and contributors
// Cloud Synchronization Operations Dashboard (`jk-cloud-sync-monitor`).

frappe.pages['jk-cloud-sync-monitor'].on_page_load = function (wrapper) {
	const page = frappe.ui.make_app_page({
		parent: wrapper,
		title: __('Cloud Sync Monitor'),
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
		if (['HEALTHY', 'ONLINE', 'PROCESSED', 'OK'].includes(st)) return 'jk-pill jk-pill-green';
		if (['DEGRADED', 'STALE', 'BUSY', 'STAGE2_RETRY_WAIT', 'STAGE3_RETRY_WAIT', 'BLOCKED_BY_DEPENDENCY', 'RETRY_WAIT'].includes(st))
			return 'jk-pill jk-pill-yellow';
		if (['CRITICAL', 'UNHEALTHY', 'OFFLINE', 'STUCK', 'DEAD_LETTER', 'FAILED', 'ERROR'].includes(st))
			return 'jk-pill jk-pill-red';
		if (['RECEIVED', 'STAGE2_DONE', 'STAGE2_PROCESSING', 'STAGE3_PROCESSING', 'IDLE'].includes(st))
			return 'jk-pill jk-pill-blue';
		return 'jk-pill jk-pill-grey';
	};

	const state = {
		filters: {
			time_range: '24h',
			branch_id: '',
			worker_id: '',
			queue_name: '',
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
	const $branches = $('<div class="jk-section-card"></div>').appendTo($root);
	const $events = $('<div class="jk-section-card"></div>').appendTo($root);

	page.set_primary_action(__('Refresh'), () => loadData(), 'refresh');
	page.add_inner_button(__('Branch Sync Inbox'), () => frappe.set_route('List', 'Branch Sync Inbox'));
	page.add_inner_button(__('Cloud Master Monitor'), () => frappe.set_route('jk-cloud-master-monitor'));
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

		addSelect('branch_id', __('Branch'), opts.branches);
		addSelect('status', __('Status'), opts.statuses);
		addSelect('event_type', __('Event Type'), opts.event_types);
		addSelect('error_category', __('Error Category'), opts.error_categories);
		addSelect('queue_name', __('Queue'), opts.queues);
		addSelect('worker_id', __('Worker'), opts.workers);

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
		const redisBadge = `<span class="${pillClass(infra.redis_ok ? 'OK' : 'ERROR')}">Redis: ${infra.redis_ok ? 'OK (' + (infra.redis_latency_ms || 0) + 'ms)' : 'DOWN'}</span>`;
		const dbBadge = `<span class="${pillClass(infra.db_ok ? 'OK' : 'ERROR')}">MariaDB: ${infra.db_ok ? 'OK (' + (infra.db_latency_ms || 0) + 'ms)' : 'DOWN'}</span>`;
		const cfgBadge = `<span class="${pillClass(drift.in_sync || drift.supervisor_conf_present === false ? 'OK' : 'DEGRADED')}">Worker Config: ${drift.supervisor_conf_present === false ? 'Local (No Supervisor)' : (drift.in_sync ? 'In Sync' : 'Drift')}</span>`;
		const v2Badge = `<span class="${pillClass(data.sync_v2_enabled ? 'OK' : 'UNKNOWN')}">Sync V2: ${data.sync_v2_enabled ? 'Enabled' : 'Disabled'}</span>`;

		$banner.html(`
			<div class="jk-health-banner status-${esc(oh.status)}">
				<div>
					<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
						<strong style="font-size:15px;">${__('Cloud Pipeline Health')}:</strong>
						<span class="${pillClass(oh.status)}">${esc(oh.status)}</span>
						${v2Badge} ${redisBadge} ${dbBadge} ${cfgBadge}
					</div>
					<div class="text-muted small mt-1">${(oh.reasons || []).map(esc).join(' • ')}</div>
				</div>
				<div class="text-muted small">${__('Checked')}: ${esc(data.checked_at)}</div>
			</div>
		`);

		$alerts.empty();
		(data.alerts || []).forEach((a) => {
			$alerts.append(`<div class="alert alert-${esc(a.level)} py-2 px-3 mb-2"><strong>${esc(a.title)}:</strong> ${esc(a.message)}</div>`);
		});
	}

	function renderKPIs(data) {
		const ws = (data.workers || {}).summary || {};
		const p = data.processing || {};
		const s1 = p.stage1 || {};
		const s2 = p.stage2 || {};
		const s3 = p.stage3 || {};
		const dur = p.duration_ms || {};
		const oldest = p.oldest_pending;

		const cards = [
			[__('Workers Online'), `${ws.online || 0} / ${ws.total || 0}`, `${__('Healthy')}: ${ws.healthy || 0} | ${__('Busy')}: ${ws.busy || 0} | ${__('Stale')}: ${ws.stale || 0}`],
			[__('Events Received'), p.total_received || 0, `Stage 1 Acc: ${s1.accepted || 0} | Rej: ${s1.rejected || 0}`],
			[__('Stage 2 Queue'), `${s2.pending || 0} / ${s2.processing || 0}`, `Done: ${s2.completed || 0} | Retry: ${s2.retry || 0}`],
			[__('Stage 3 Queue'), `${s3.pending || 0} / ${s3.processing || 0}`, `Done: ${s3.completed || 0} | Retry: ${s3.retry || 0}`],
			[__('Blocked / DLQ / Fail'), `${p.blocked_dependency || 0} / ${p.dead_letter || 0} / ${p.permanent_failure || 0}`, `Expired Leases: ${p.expired_leases || 0}`],
			[__('Throughput & Backlog'), `${p.throughput_per_min || 0}/min`, oldest ? `Oldest: ${fmtDur(oldest.age_seconds)} (${oldest.branch_id})` : __('Backlog Empty')],
			[__('Duration (avg/p50/max)'), dur.sample_count ? `${dur.avg} / ${dur.median} / ${dur.max} ms` : '—', `Samples: ${dur.sample_count || 0}`],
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

		const $c1 = $('<div class="jk-section-card"><div class="jk-section-title"><span></span></div><div class="jk-chart-slot"></div></div>');
		$c1.find('.jk-section-title span').text(__('Throughput & Outcome Trend'));
		const $c2 = $('<div class="jk-section-card"><div class="jk-section-title"><span></span></div><div class="jk-chart-slot"></div></div>');
		$c2.find('.jk-section-title span').text(__('Backlog Depth & Avg Duration (ms)'));
		$charts.append($c1, $c2);

		if (pts.length && window.frappe && frappe.Chart) {
			new frappe.Chart($c1.find('.jk-chart-slot')[0], {
				type: 'line',
				height: 220,
				data: {
					labels: charts.labels,
					datasets: [
						{ name: __('Processed'), values: pts.map((x) => x.processed || 0) },
						{ name: __('Accepted'), values: pts.map((x) => x.accepted || 0) },
						{ name: __('Retried'), values: pts.map((x) => x.retried || 0) },
						{ name: __('Failed/DLQ'), values: pts.map((x) => (x.failed || 0) + (x.dead_letter || 0)) },
					],
				},
				colors: ['#2e7d32', '#1976d2', '#ed6c02', '#d32f2f'],
			});
			new frappe.Chart($c2.find('.jk-chart-slot')[0], {
				type: 'line',
				height: 220,
				data: {
					labels: charts.labels,
					datasets: [
						{ name: __('Stage 2 Backlog'), values: pts.map((x) => x.stage2_backlog || 0) },
						{ name: __('Stage 3 Backlog'), values: pts.map((x) => x.stage3_backlog || 0) },
						{ name: __('Avg Duration (ms)'), values: pts.map((x) => x.avg_duration_ms || 0) },
					],
				},
				colors: ['#0288d1', '#7b1fa2', '#455a64'],
			});
		} else {
			$c1.find('.jk-chart-slot').html(`<p class="text-muted small py-4 text-center">${__('No metric buckets recorded in selected time range yet.')}</p>`);
			$c2.find('.jk-chart-slot').html(`<p class="text-muted small py-4 text-center">${__('No backlog snapshots recorded in selected time range yet.')}</p>`);
		}
	}

	function renderWorkers(data) {
		const items = (data.workers || {}).items || [];
		const rowsHtml = items.length
			? items
					.map(
						(w) => `
						<tr>
							<td class="jk-mono">${esc(w.worker_name || w.worker_id)}</td>
							<td>${esc(w.queue_name)}</td>
							<td>${esc(w.node_name)} / ${esc(w.pid || '—')}</td>
							<td><span class="${pillClass(w.online_status)}">${esc(w.online_status)}</span> <span class="${pillClass(w.health_status)}">${esc(w.health_status)}</span>${w.activity_status && w.activity_status !== w.online_status ? ` <span class="${pillClass(w.activity_status)}">${esc(w.activity_status)}</span>` : ''}</td>
							<td>${esc(w.last_heartbeat_at || '—')} (${fmtDur(w.heartbeat_age_seconds)})</td>
							<td>${fmtDur(w.uptime_seconds)}</td>
							<td class="jk-mono">${esc(w.current_event_id || w.current_job_id || '—')} ${w.current_job_duration_seconds != null ? '(' + fmtDur(w.current_job_duration_seconds) + ')' : ''}</td>
							<td class="jk-mono">${esc(w.last_completed_job || '—')}</td>
							<td>${esc(w.success_count)} / ${esc(w.failure_count)}</td>
							<td class="text-danger">${esc(w.last_error || (w.issues || []).join(', ') || '—')}</td>
						</tr>`
					)
					.join('')
			: `<tr><td colspan="10" class="text-center text-muted py-3">${__('No Cloud workers registered or matching filter.')}</td></tr>`;

		$workers.html(`
			<div class="jk-section-title"><span>${__('Registered Cloud Workers')} (${items.length})</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr>
						<th>${__('Worker')}</th><th>${__('Queue')}</th><th>${__('Node / PID')}</th>
						<th>${__('Status')}</th><th>${__('Last Heartbeat')}</th><th>${__('Uptime')}</th>
						<th>${__('Current Job/Event')}</th><th>${__('Last Completed')}</th>
						<th>${__('OK / Fail')}</th><th>${__('Last Error / Issues')}</th>
					</tr></thead>
					<tbody>${rowsHtml}</tbody>
				</table>
			</div>
		`);
	}

	function renderBranches(data) {
		const items = data.per_branch || [];
		const rowsHtml = items.length
			? items
					.map(
						(b) => `
						<tr>
							<td><strong>${esc(b.branch_id)}</strong> (${esc(b.branch_name)})</td>
							<td><span class="${pillClass(b.is_active ? 'OK' : 'OFFLINE')}">${b.is_active ? __('Active') : __('Inactive')}</span></td>
							<td>${esc(b.cursor_seq)}</td>
							<td>${esc(b.total_events)}</td>
							<td>${esc(b.pending_stage2)} / ${esc(b.pending_stage3)}</td>
							<td>${esc(b.blocked)} / ${esc(b.dead_letter)} / ${esc(b.failed)}</td>
							<td>${esc(b.processed)}</td>
							<td>${fmtDur(b.oldest_pending_age_seconds)}</td>
							<td>${esc(b.last_event_at || '—')}</td>
						</tr>`
					)
					.join('')
			: `<tr><td colspan="9" class="text-center text-muted py-3">${__('No branch activity yet.')}</td></tr>`;

		$branches.html(`
			<div class="jk-section-title"><span>${__('Per-Branch Statistics')}</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr>
						<th>${__('Branch')}</th><th>${__('Active')}</th><th>${__('Status Cursor')}</th>
						<th>${__('Total')}</th><th>${__('S2 / S3 Pending')}</th>
						<th>${__('Blocked / DLQ / Fail')}</th><th>${__('Processed')}</th>
						<th>${__('Oldest Open')}</th><th>${__('Last Event')}</th>
					</tr></thead>
					<tbody>${rowsHtml}</tbody>
				</table>
			</div>
		`);
	}

	function showDetailModal(name) {
		frappe.call({
			method: 'jk_sync.sync.dashboard_api.get_sync_event_detail',
			args: { doctype: 'Branch Sync Inbox', name },
			callback(r) {
				const d = r.message || {};
				const html = Object.keys(d)
					.map((k) => `<tr><th style="width:200px;">${esc(k)}</th><td class="jk-mono" style="white-space:pre-wrap;">${esc(d[k] == null ? '—' : d[k])}</td></tr>`)
					.join('');
				const dlg = new frappe.ui.Dialog({
					title: `${__('Inbox Event')}: ${esc(name)}`,
					size: 'large',
					fields: [{ fieldtype: 'HTML', options: `<div class="jk-table-wrap"><table class="table table-bordered">${html}</table></div>` }],
					primary_action_label: __('Open Document'),
					primary_action: () => {
						dlg.hide();
						frappe.set_route('Form', 'Branch Sync Inbox', name);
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
							<td><a href="#" class="jk-open-detail" data-name="${esc(row.name)}">${esc(row.branch_id)} #${esc(row.branch_seq_id)}</a><div class="jk-mono text-muted">${esc(row.event_id)}</div></td>
							<td>${esc(row.event_type)}<div class="small text-muted">${esc(row.source_doctype)}: ${esc(row.source_docname)}</div></td>
							<td><span class="${pillClass(row.status)}">${esc(row.status)}</span></td>
							<td>${esc(row.error_category || '—')}<div class="small text-danger">${esc(row.last_error_summary || row.blocked_reason_summary || '')}</div></td>
							<td>${esc(row.retry_count)}</td>
							<td class="jk-mono">${esc(row.remote_docname || row.consolidated_sales_invoice || '—')}</td>
							<td>${esc(row.creation)}</td>
							<td>
								<button class="btn btn-xs btn-default jk-open-detail" data-name="${esc(row.name)}">${__('Inspect')}</button>
								${['DEAD_LETTER', 'FAILED', 'STAGE2_RETRY_WAIT', 'STAGE3_RETRY_WAIT', 'BLOCKED_BY_DEPENDENCY'].includes(row.status) ? `<button class="btn btn-xs btn-warning jk-retry-btn" data-name="${esc(row.name)}" data-status="${esc(row.status)}">${__('Retry')}</button>` : ''}
							</td>
						</tr>`
					)
					.join('')
			: `<tr><td colspan="8" class="text-center text-muted py-3">${__('No Inbox events match current filters.')}</td></tr>`;

		$events.html(`
			<div class="jk-section-title"><span>${__('Inbox Events Drill-Down')} (${ev.total})</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr>
						<th>${__('Branch / Seq / Event ID')}</th><th>${__('Type / Source Doc')}</th><th>${__('Status')}</th>
						<th>${__('Error / Block Reason')}</th><th>${__('Retries')}</th><th>${__('Cloud Doc')}</th>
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
			const st = $(this).data('status');
			frappe.prompt(
				[{ fieldtype: 'Small Text', fieldname: 'reason', label: __('Retry Reason'), reqd: 1, default: 'Manual retry from Cloud Monitor' }],
				(vals) => {
					frappe.call({
						method: 'jk_sync.sync.retry_ops.bulk_retry_inbox_events',
						args: { names: JSON.stringify([name]), reason: vals.reason, allow_dead_letter: st === 'DEAD_LETTER' ? 1 : 0 },
						callback: () => loadData(),
					});
				},
				__('Retry Inbox Event'),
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
			method: 'jk_sync.sync.dashboard_api.get_cloud_dashboard_data',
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
				renderBranches(data);
				renderEvents(data);
			},
		});
	}

	loadData();
	state.timer = setInterval(() => {
		if (state.autoRefresh && !document.hidden && frappe.get_route_str() === 'jk-cloud-sync-monitor') {
			loadData();
		}
	}, 10000);
	$(wrapper).on('remove', () => clearInterval(state.timer));
};
