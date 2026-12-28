// Copyright (c) 2026, Jahan Kodak and contributors
// Cloud Master-Data & Stock Sync Operations Dashboard (`jk-cloud-master-monitor`).

frappe.pages['jk-cloud-master-monitor'].on_page_load = function (wrapper) {
	const page = frappe.ui.make_app_page({
		parent: wrapper,
		title: __('Cloud Master Sync Monitor'),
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
		if (['HEALTHY', 'ACKNOWLEDGED', 'SUCCESS', 'OK', 'Active'].includes(st)) return 'jk-pill jk-pill-green';
		if (['DEGRADED', 'FETCHED', 'NEVER_POLLED'].includes(st)) return 'jk-pill jk-pill-yellow';
		if (['CRITICAL', 'FAILED', 'ERROR', 'Inactive'].includes(st)) return 'jk-pill jk-pill-red';
		if (['PENDING'].includes(st)) return 'jk-pill jk-pill-blue';
		return 'jk-pill jk-pill-grey';
	};

	const state = {
		filters: {
			time_range: '24h',
			branch_id: '',
			stock_status: '',
			doctype: '',
			search: '',
			page: 1,
			page_size: 25,
		},
		autoRefresh: true,
		timer: null,
	};

	const $root = $('<div class="jk-sync-dash"></div>').appendTo(page.main);
	const $banner = $('<div></div>').appendTo($root);
	const $filters = $('<div class="jk-filters-bar"></div>').appendTo($root);
	const $kpis = $('<div class="jk-kpi-grid"></div>').appendTo($root);
	const $branches = $('<div class="jk-section-card"></div>').appendTo($root);
	const $stockLogs = $('<div class="jk-section-card"></div>').appendTo($root);
	const $masterStats = $('<div class="jk-section-card"></div>').appendTo($root);
	const $recentMaster = $('<div class="jk-section-card"></div>').appendTo($root);
	const $renamesAndErrors = $('<div class="jk-section-card"></div>').appendTo($root);

	page.set_primary_action(__('Refresh'), () => loadData(), 'refresh');
	page.add_inner_button(__('Cloud POS Sync Monitor'), () => frappe.set_route('jk-cloud-sync-monitor'));
	page.add_inner_button(__('Cloud Stock Sync Logs'), () => frappe.set_route('List', 'Cloud Stock Sync Log'));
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
		addSelect('stock_status', __('Stock Sync Status'), opts.stock_statuses);
		addSelect('doctype', __('Master DocType'), opts.doctypes);

		const $searchWrap = $(
			`<div><label class="text-muted small mb-1">${__('Search')}</label><input type="text" class="form-control input-xs" placeholder="${esc(__('Item / Warehouse / Name'))}" value="${esc(state.filters.search)}"></div>`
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
		$banner.html(`
			<div class="jk-health-banner status-${esc(oh.status)}">
				<div>
					<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
						<strong style="font-size:15px;">${__('Cloud Master-Data & Stock Distribution')}:</strong>
						<span class="${pillClass(oh.status)}">${esc(oh.status)}</span>
						<span class="${pillClass(infra.scheduler_enabled ? 'OK' : 'FAILED')}">Scheduler: ${infra.scheduler_enabled ? 'ON' : 'OFF'}</span>
						<span class="${pillClass(infra.db_ok ? 'OK' : 'FAILED')}">MariaDB: ${infra.db_ok ? 'OK (' + (infra.db_latency_ms || 0) + 'ms)' : 'DOWN'}</span>
					</div>
					<div class="text-muted small mt-1">${(oh.reasons || []).map(esc).join(' • ')}</div>
				</div>
				<div class="text-muted small">${__('Checked')}: ${esc(data.checked_at)}</div>
			</div>
		`);
	}

	function renderKPIs(data) {
		const s = data.stock_summary || {};
		const polls = data.branch_polls || [];
		const activePolls = polls.filter((b) => b.is_active && b.last_poll_at).length;
		const modInRange = (data.master_by_doctype || []).reduce((acc, x) => acc + (x.modified_in_range || 0), 0);

		const cards = [
			[__('Stock Pending / Fetched'), `${s.pending || 0} / ${s.fetched || 0}`, __('Waiting for branch ACK')],
			[__('Stock Acknowledged'), s.acknowledged || 0, __('Confirmed applied on branch')],
			[__('Stock Failed on Branch'), s.failed || 0, __('Requires inspection & retry')],
			[__('Branches Polling'), `${activePolls} / ${polls.length}`, __('Tracked via get_master_updates')],
			[__('Master Changes (Window)'), modInRange, __('Across tracked master DocTypes')],
			[__('Renames / Errors'), `${(data.rename_logs || []).length} / ${(data.error_logs || []).length}`, __('Recent renames & expansion errors')],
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

	function renderBranchPolls(data) {
		const items = data.branch_polls || [];
		const rowsHtml = items.length
			? items
					.map(
						(b) => `
						<tr>
							<td><strong>${esc(b.branch_id)}</strong></td>
							<td><span class="${pillClass(b.is_active ? 'Active' : 'Inactive')}">${b.is_active ? __('Active') : __('Inactive')}</span></td>
							<td>${esc(b.last_poll_at || '—')} ${b.poll_age_seconds != null ? '(' + fmtDur(b.poll_age_seconds) + ' ago)' : ''}</td>
							<td class="jk-mono">${esc(b.branch_cursor_sent || '—')} -> ${esc(b.cloud_next_cursor || '—')}</td>
							<td>${esc(b.master_records_sent)} / ${esc(b.stock_deltas_sent)} / ${esc(b.rename_logs_sent)}</td>
							<td>${esc(b.pending_stock)} / ${esc(b.fetched_stock)} / <span class="${b.failed_stock ? 'text-danger font-weight-bold' : ''}">${esc(b.failed_stock)}</span> / ${esc(b.acknowledged_stock)}</td>
							<td><span class="${pillClass(b.last_status)}">${esc(b.last_status)}</span></td>
						</tr>`
					)
					.join('')
			: `<tr><td colspan="7" class="text-center text-muted py-3">${__('No Cloud Branch Master records found.')}</td></tr>`;

		$branches.html(`
			<div class="jk-section-title"><span>${__('Per-Branch Master Poll & Stock Status')}</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr>
						<th>${__('Branch')}</th><th>${__('Active')}</th><th>${__('Last Master Poll')}</th>
						<th>${__('Cursor Sent -> Next')}</th><th>${__('Last Sent (Master/Stock/Rename)')}</th>
						<th>${__('Stock (Pend/Fetch/Fail/Ack)')}</th><th>${__('Poll Status')}</th>
					</tr></thead>
					<tbody>${rowsHtml}</tbody>
				</table>
			</div>
		`);
	}

	function renderStockLogs(data) {
		const sl = data.stock_logs || { total: 0, page: 1, total_pages: 1, items: [] };
		const rowsHtml = (sl.items || []).length
			? sl.items
					.map(
						(r) => `
						<tr>
							<td class="jk-mono"><a href="/app/cloud-stock-sync-log/${encodeURIComponent(r.name)}">${esc(r.name)}</a></td>
							<td><strong>${esc(r.branch_id)}</strong></td>
							<td>${esc(r.item_code)}<div class="small text-muted">${esc(r.warehouse)}</div></td>
							<td><strong>${esc(r.qty_change)}</strong></td>
							<td>${esc(r.reference_doctype || '—')}: ${esc(r.reference_name || '—')}</td>
							<td><span class="${pillClass(r.sync_status)}">${esc(r.sync_status)}</span> <span class="small text-muted">is_synced=${esc(r.is_synced)}</span></td>
							<td class="jk-mono">${esc(r.local_stock_entry || '—')}</td>
							<td class="text-danger small">${esc(r.branch_error || '—')}</td>
							<td>${esc(r.acknowledged_at || r.last_fetched_at || r.creation)}</td>
							<td>${r.sync_status !== 'ACKNOWLEDGED' ? `<button class="btn btn-xs btn-warning jk-reset-stock" data-name="${esc(r.name)}">${__('Reset Pending')}</button>` : ''}</td>
						</tr>`
					)
					.join('')
			: `<tr><td colspan="10" class="text-center text-muted py-3">${__('No Cloud Stock Sync Log records match current filters.')}</td></tr>`;

		$stockLogs.html(`
			<div class="jk-section-title"><span>${__('Cloud Stock Sync Log (End-to-End Branch Delivery Status)')} (${sl.total})</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr>
						<th>${__('ID')}</th><th>${__('Branch')}</th><th>${__('Item / Warehouse')}</th>
						<th>${__('Qty')}</th><th>${__('Cloud Voucher')}</th><th>${__('True Status')}</th>
						<th>${__('Local Stock Entry')}</th><th>${__('Branch Error')}</th><th>${__('Updated')}</th><th>${__('Action')}</th>
					</tr></thead>
					<tbody>${rowsHtml}</tbody>
				</table>
			</div>
			<div class="jk-pager">
				<span>${__('Page')} ${sl.page} / ${sl.total_pages} (${sl.total} ${__('records')})</span>
				<div>
					<button class="btn btn-xs btn-default jk-prev" ${sl.page <= 1 ? 'disabled' : ''}>${__('Prev')}</button>
					<button class="btn btn-xs btn-default jk-next" ${sl.page >= sl.total_pages ? 'disabled' : ''}>${__('Next')}</button>
				</div>
			</div>
		`);

		$stockLogs.find('.jk-reset-stock').on('click', function () {
			const name = $(this).data('name');
			frappe.call({
				method: 'jk_sync.sync.master_data.reset_failed_cloud_stock_logs',
				args: { names: JSON.stringify([name]) },
				callback: () => loadData(),
			});
		});
		$stockLogs.find('.jk-prev').on('click', () => {
			if (state.filters.page > 1) { state.filters.page -= 1; loadData(); }
		});
		$stockLogs.find('.jk-next').on('click', () => {
			if (state.filters.page < sl.total_pages) { state.filters.page += 1; loadData(); }
		});
	}

	function renderMasterStatsAndRecent(data) {
		const authPerms = data.authoritative_permissions || [];
		const authHtml = authPerms.length
			? `
			<div class="jk-section-title"><span>${__('Authoritative Permission & Dashboard Mirrors (Cloud Source of Truth)')}</span><span class="small text-muted">${__('Compared live via SHA-256 on every branch poll (includes additions, edits, and deletions)')}</span></div>
			<div class="jk-table-wrap mb-3">
				<table class="table table-bordered table-hover">
					<thead><tr><th>${__('Permission DocType')}</th><th>${__('Sync Mode')}</th><th>${__('Active Rows')}</th><th>${__('Live SHA-256 Fingerprint')}</th></tr></thead>
					<tbody>${authPerms.map((p) => `<tr><td><strong>${esc(p.doctype)}</strong></td><td><span class="jk-pill jk-pill-blue">${esc(p.kind)}</span></td><td>${esc(p.count)}</td><td class="jk-mono" title="${esc(p.sha256)}">${esc(p.short_sha256)}</td></tr>`).join('')}</tbody>
				</table>
			</div>`
			: '';

		const stats = data.master_by_doctype || [];
		$masterStats.html(`
			${authHtml}
			<div class="jk-section-title"><span>${__('Master Data Inventory & Activity on Cloud')}</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr><th>${__('DocType')}</th><th>${__('Total Records')}</th><th>${__('Modified in Window')}</th><th>${__('Latest Modified')}</th></tr></thead>
					<tbody>${stats.map((s) => `<tr><td><strong>${esc(s.doctype)}</strong></td><td>${esc(s.total)}</td><td>${esc(s.modified_in_range)}</td><td>${esc(s.last_modified_at || '—')}</td></tr>`).join('')}</tbody>
				</table>
			</div>
		`);

		const recs = data.recent_master_records || [];
		$recentMaster.html(`
			<div class="jk-section-title"><span>${__('Recently Modified Master Records (Served to Branches)')} (${recs.length})</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr><th>${__('DocType')}</th><th>${__('Name')}</th><th>${__('Modified')}</th><th>${__('Created')}</th></tr></thead>
					<tbody>${recs.length ? recs.map((r) => `<tr><td>${esc(r.doctype)}</td><td class="jk-mono">${esc(r.name)}</td><td>${esc(r.modified)}</td><td>${esc(r.creation)}</td></tr>`).join('') : `<tr><td colspan="4" class="text-center text-muted py-3">${__('No recent modifications in selected window.')}</td></tr>`}</tbody>
				</table>
			</div>
		`);

		const renames = data.rename_logs || [];
		const errs = data.error_logs || [];
		$renamesAndErrors.html(`
			<div class="jk-section-title"><span>${__('Recent Rename Logs')} (${renames.length}) & ${__('Master Expansion Errors')} (${errs.length})</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover mb-3">
					<thead><tr><th>${__('Rename DocType')}</th><th>${__('Old Name')}</th><th>${__('New Name')}</th><th>${__('Created')}</th></tr></thead>
					<tbody>${renames.length ? renames.map((r) => `<tr><td>${esc(r.reference_doctype)}</td><td class="jk-mono">${esc(r.old_name)}</td><td class="jk-mono">${esc(r.new_name)}</td><td>${esc(r.creation)}</td></tr>`).join('') : `<tr><td colspan="4" class="text-center text-muted py-2">${__('No rename logs.')}</td></tr>`}</tbody>
				</table>
				${errs.length ? `<table class="table table-bordered table-hover"><thead><tr><th>${__('Error Log')}</th><th>${__('Method')}</th><th>${__('Details')}</th><th>${__('Created')}</th></tr></thead><tbody>${errs.map((e) => `<tr><td class="jk-mono">${esc(e.name)}</td><td>${esc(e.method)}</td><td class="text-danger small">${esc(e.error)}</td><td>${esc(e.creation)}</td></tr>`).join('')}</tbody></table>` : ''}
			</div>
		`);
	}

	let filtersInitialized = false;
	function loadData() {
		frappe.call({
			method: 'jk_sync.sync.master_dashboard_api.get_cloud_master_dashboard_data',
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
				renderBranchPolls(data);
				renderStockLogs(data);
				renderMasterStatsAndRecent(data);
			},
		});
	}

	loadData();
	state.timer = setInterval(() => {
		if (state.autoRefresh && !document.hidden && frappe.get_route_str() === 'jk-cloud-master-monitor') {
			loadData();
		}
	}, 10000);
	$(wrapper).on('remove', () => clearInterval(state.timer));
};
