// Copyright (c) 2026, Jahan Kodak and contributors
// Local Branch Master-Data & Stock Sync Operations Dashboard (`jk-branch-master-monitor`).

frappe.pages['jk-branch-master-monitor'].on_page_load = function (wrapper) {
	const page = frappe.ui.make_app_page({
		parent: wrapper,
		title: __('Branch Master Sync Monitor'),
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
		if (['HEALTHY', 'ONLINE', 'PROCESSED', 'SUCCESS', 'Success', 'OK'].includes(st)) return 'jk-pill jk-pill-green';
		if (['DEGRADED', 'PARTIAL_ERROR', 'STALE', 'PROCESSING'].includes(st)) return 'jk-pill jk-pill-yellow';
		if (['CRITICAL', 'FAILED', 'Failed', 'OFFLINE', 'ERROR'].includes(st)) return 'jk-pill jk-pill-red';
		if (['INSERT', 'UPDATE', 'RENAME', 'SNAPSHOT'].includes(st)) return 'jk-pill jk-pill-blue';
		return 'jk-pill jk-pill-grey';
	};

	const state = {
		filters: {
			time_range: '24h',
			doctype: '',
			apply_status: '',
			stock_status: '',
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
	const $stockLogs = $('<div class="jk-section-card"></div>').appendTo($root);
	const $applyLogs = $('<div class="jk-section-card"></div>').appendTo($root);
	const $pollHistory = $('<div class="jk-section-card"></div>').appendTo($root);
	const $inventory = $('<div class="jk-section-card"></div>').appendTo($root);
	const $errors = $('<div class="jk-section-card"></div>').appendTo($root);

	page.set_primary_action(__('Poll Master Data Now'), () => {
		frappe.call({
			method: 'jk_sync.sync.master_data.poll_master_data',
			freeze: true,
			freeze_message: __('Polling Cloud for Master Data & Stock updates...'),
			callback(r) {
				const msg = (r.message && r.message.message) || __('Poll completed.');
				frappe.show_alert({ message: esc(msg), indicator: r.message && r.message.status === 'FAILED' ? 'red' : 'green' });
				loadData();
			},
		});
	}, 'refresh');
	page.add_inner_button(__('Refresh View'), () => loadData());
	page.add_inner_button(__('Branch POS Sync Monitor'), () => frappe.set_route('jk-branch-sync-monitor'));
	page.add_inner_button(__('Local Stock Sync Logs'), () => frappe.set_route('List', 'Local Stock Sync Log'));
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

		addSelect('doctype', __('Master DocType'), opts.doctypes);
		addSelect('apply_status', __('Apply Status'), opts.apply_statuses);
		addSelect('stock_status', __('Stock Status'), opts.stock_statuses);

		const $searchWrap = $(
			`<div><label class="text-muted small mb-1">${__('Search')}</label><input type="text" class="form-control input-xs" placeholder="${esc(__('Doc Name / Item / Error'))}" value="${esc(state.filters.search)}"></div>`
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
		const mp = data.master_poller || {};
		$banner.html(`
			<div class="jk-health-banner status-${esc(oh.status)}">
				<div>
					<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
						<strong style="font-size:15px;">${__('Branch')} ${esc(data.branch_id || '—')} ${__('Master Sync')}:</strong>
						<span class="${pillClass(oh.status)}">${esc(oh.status)}</span>
						<span class="${pillClass(infra.scheduler_enabled ? 'OK' : 'FAILED')}">Scheduler: ${infra.scheduler_enabled ? 'ON' : 'OFF'}</span>
						<span class="${pillClass(mp.online_status)}">Master Poller: ${esc(mp.status)}</span>
						<span class="${pillClass(infra.db_ok ? 'OK' : 'FAILED')}">MariaDB: ${infra.db_ok ? 'OK (' + (infra.db_latency_ms || 0) + 'ms)' : 'DOWN'}</span>
					</div>
					<div class="text-muted small mt-1">${(oh.reasons || []).map(esc).join(' • ')}</div>
				</div>
				<div class="text-muted small">${__('Cursor')}: ${esc(data.last_master_data_sync || 'Never')} • ${__('Checked')}: ${esc(data.checked_at)}</div>
			</div>
		`);
	}

	function renderKPIs(data) {
		const st = data.stock_summary || {};
		const ap = data.apply_summary || {};
		const mp = data.master_poller || {};
		const lp = (mp.recent_polls || [])[0];
		const cards = [
			[__('Last Master Cursor'), data.last_master_data_sync || '—', data.last_sync_age_seconds != null ? `Updated ${fmtDur(data.last_sync_age_seconds)} ago` : __('Not synced yet')],
			[__('Last Poll Outcome'), lp ? lp.status : '—', lp ? `${lp.polled_at} (${lp.duration_ms}ms)` : __('No poll history yet')],
			[__('Master Applied (OK / Fail)'), `${ap.success || 0} / ${ap.failed || 0}`, `Total in window: ${ap.total || 0}`],
			[__('Stock Deltas Processed'), st.processed || 0, `Processing: ${st.processing || 0}`],
			[__('Stock Deltas Failed'), st.failed || 0, __('Click Retry on failed deltas')],
			[__('Renames / Sync Errors'), `${(data.rename_logs || []).length} / ${(data.error_logs || []).length}`, __('Cloud Rename Log & Error Log')],
		];
		$kpis.html(
			cards
				.map(
					([lbl, val, sub]) => `
					<div class="jk-kpi-card">
						<div class="jk-kpi-label">${esc(lbl)}</div>
						<div class="jk-kpi-value" style="${String(val).length > 16 ? 'font-size:15px;' : ''}">${esc(val)}</div>
						<div class="jk-kpi-sub">${esc(sub)}</div>
					</div>`
				)
				.join('')
		);
	}

	function renderStockLogs(data) {
		const sl = data.stock_logs || { total: 0, page: 1, total_pages: 1, items: [] };
		const hasFailed = (sl.items || []).some((x) => x.status === 'FAILED');
		const rowsHtml = (sl.items || []).length
			? sl.items
					.map(
						(r) => `
						<tr>
							<td class="jk-mono"><a href="/app/local-stock-sync-log/${encodeURIComponent(r.name)}">${esc(r.stock_delta_id)}</a></td>
							<td><span class="${pillClass(r.status)}">${esc(r.status)}</span></td>
							<td>${esc(r.item_code)}<div class="small text-muted">${esc(r.warehouse)}</div></td>
							<td><strong>${esc(r.qty_change)}</strong></td>
							<td>${esc(r.reference_doctype || '—')}: ${esc(r.reference_name || '—')}</td>
							<td class="jk-mono">${r.stock_entry ? `<a href="/app/stock-entry/${encodeURIComponent(r.stock_entry)}">${esc(r.stock_entry)}</a>` : '—'}</td>
							<td>${esc(r.retry_count)}</td>
							<td class="text-danger small">${esc(r.error_message || '—')}</td>
							<td>${esc(r.last_attempt_at || r.modified)}</td>
						</tr>`
					)
					.join('')
			: `<tr><td colspan="9" class="text-center text-muted py-3">${__('No Local Stock Sync Log records match current filters.')}</td></tr>`;

		$stockLogs.html(`
			<div class="jk-section-title">
				<span>${__('Local Stock Sync Log (Received Deltas & Failures)')} (${sl.total})</span>
				${hasFailed ? `<button class="btn btn-xs btn-warning jk-retry-failed-stock">${__('Retry Failed Stock Deltas')}</button>` : ''}
			</div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr>
						<th>${__('Delta ID')}</th><th>${__('Status')}</th><th>${__('Item / Warehouse')}</th>
						<th>${__('Qty')}</th><th>${__('Cloud Ref')}</th><th>${__('Local Stock Entry')}</th>
						<th>${__('Retries')}</th><th>${__('Error Message')}</th><th>${__('Last Attempt')}</th>
					</tr></thead>
					<tbody>${rowsHtml}</tbody>
				</table>
			</div>
		`);
		$stockLogs.find('.jk-retry-failed-stock').on('click', () => {
			frappe.call({
				method: 'jk_sync.sync.master_data.retry_local_failed_stock_deltas',
				freeze: true,
				callback: () => loadData(),
			});
		});
	}

	function renderApplyLogs(data) {
		const al = data.apply_logs || { total: 0, page: 1, total_pages: 1, items: [] };
		const byDt = (data.apply_summary || {}).by_doctype || [];
		const summaryPills = byDt
			.map((x) => `<span class="jk-pill jk-pill-blue mr-1">${esc(x.reference_doctype)}: ${esc(x.success)} OK${x.failed ? ' / ' + esc(x.failed) + ' Fail' : ''}</span>`)
			.join(' ');

		const rowsHtml = (al.items || []).length
			? al.items
					.map(
						(r) => `
						<tr>
							<td><strong>${esc(r.reference_doctype)}</strong></td>
							<td class="jk-mono">${esc(r.reference_name)}</td>
							<td><span class="${pillClass(r.action)}">${esc(r.action)}</span></td>
							<td><span class="${pillClass(r.status)}">${esc(r.status)}</span></td>
							<td class="text-danger small">${esc(r.error_message || '—')}</td>
							<td>${esc(r.synced_at)}</td>
						</tr>`
					)
					.join('')
			: `<tr><td colspan="6" class="text-center text-muted py-3">${__('No master record apply events recorded in selected window yet.')}</td></tr>`;

		$applyLogs.html(`
			<div class="jk-section-title"><span>${__('Master Data Sync Audit Log (Items, Customers, Employees, Roles, Pages, Permissions, Dashboards, etc.)')} (${al.total})</span></div>
			${summaryPills ? `<div class="mb-2">${summaryPills}</div>` : ''}
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr><th>${__('DocType')}</th><th>${__('Record Name')}</th><th>${__('Action')}</th><th>${__('Status')}</th><th>${__('Error')}</th><th>${__('Synced At')}</th></tr></thead>
					<tbody>${rowsHtml}</tbody>
				</table>
			</div>
			<div class="jk-pager">
				<span>${__('Page')} ${al.page} / ${al.total_pages} (${al.total} ${__('records')})</span>
				<div>
					<button class="btn btn-xs btn-default jk-prev" ${al.page <= 1 ? 'disabled' : ''}>${__('Prev')}</button>
					<button class="btn btn-xs btn-default jk-next" ${al.page >= al.total_pages ? 'disabled' : ''}>${__('Next')}</button>
				</div>
			</div>
		`);
		$applyLogs.find('.jk-prev').on('click', () => {
			if (state.filters.page > 1) { state.filters.page -= 1; loadData(); }
		});
		$applyLogs.find('.jk-next').on('click', () => {
			if (state.filters.page < al.total_pages) { state.filters.page += 1; loadData(); }
		});
	}

	function renderPollsInventoryErrors(data) {
		const polls = (data.master_poller || {}).recent_polls || [];
		$pollHistory.html(`
			<div class="jk-section-title"><span>${__('Recent Master Poll History')}</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr><th>${__('Polled At')}</th><th>${__('Status')}</th><th>${__('Cursor Before -> After')}</th><th>${__('Master / Stock / Rename / Err')}</th><th>${__('Duration')}</th><th>${__('Error')}</th></tr></thead>
					<tbody>${polls.length ? polls.map((p) => `<tr><td>${esc(p.polled_at)}</td><td><span class="${pillClass(p.status)}">${esc(p.status)}</span></td><td class="jk-mono">${esc(p.cursor_before || '—')} -> ${esc(p.cursor_after || '—')}</td><td>${esc(p.master_count)} / ${esc(p.stock_count)} / ${esc(p.rename_count)} / ${esc(p.error_count)}</td><td>${esc(p.duration_ms)} ms</td><td class="text-danger small">${esc(p.error_message || '—')}</td></tr>`).join('') : `<tr><td colspan="6" class="text-center text-muted py-2">${__('No poll cycles recorded yet.')}</td></tr>`}</tbody>
				</table>
			</div>
		`);

		const authPerms = data.authoritative_permissions || [];
		const bs = data.bootstrap_status || null;
		const bsBadge = bs
			? (bs.is_complete
				? `<span class="jk-pill jk-pill-green">${__('One-Time Backfill Complete')} (${esc(bs.completed_count)}/${esc(bs.total_eligible)})</span>`
				: `<span class="jk-pill jk-pill-yellow">${__('Backfill Pending')} (${esc(bs.completed_count)}/${esc(bs.total_eligible)}): ${esc((bs.pending_doctypes || []).join(', '))}</span>`)
			: '';
		const authHtml = authPerms.length
			? `
			<div class="jk-section-title"><span>${__('Authoritative Permission & Dashboard Mirrors (Local Copy)')}</span>${bsBadge}</div>
			<div class="jk-table-wrap mb-3">
				<table class="table table-bordered table-hover">
					<thead><tr><th>${__('Permission DocType')}</th><th>${__('Sync Mode')}</th><th>${__('Local Rows')}</th><th>${__('Live SHA-256 Fingerprint')}</th></tr></thead>
					<tbody>${authPerms.map((p) => `<tr><td><strong>${esc(p.doctype)}</strong></td><td><span class="jk-pill jk-pill-blue">${esc(p.kind)}</span></td><td>${esc(p.count)}</td><td class="jk-mono" title="${esc(p.sha256)}">${esc(p.short_sha256)}</td></tr>`).join('')}</tbody>
				</table>
			</div>`
			: '';

		const inv = data.local_inventory || [];
		$inventory.html(`
			${authHtml}
			<div class="jk-section-title"><span>${__('Local Master Data Inventory Snapshot')}</span></div>
			<div class="jk-table-wrap">
				<table class="table table-bordered table-hover">
					<thead><tr><th>${__('DocType')}</th><th>${__('Local Count')}</th><th>${__('Latest Modified')}</th></tr></thead>
					<tbody>${inv.map((i) => `<tr><td><strong>${esc(i.doctype)}</strong></td><td>${esc(i.count)}</td><td>${esc(i.last_modified_at || '—')}</td></tr>`).join('')}</tbody>
				</table>
			</div>
		`);

		const errs = data.error_logs || [];
		const renames = data.rename_logs || [];
		$errors.html(`
			<div class="jk-section-title"><span>${__('Master Sync Errors')} (${errs.length}) & ${__('Local Rename Logs')} (${renames.length})</span></div>
			<div class="jk-table-wrap">
				${errs.length ? `<table class="table table-bordered table-hover mb-3"><thead><tr><th>${__('Error Log')}</th><th>${__('Category')}</th><th>${__('Details')}</th><th>${__('Created')}</th></tr></thead><tbody>${errs.map((e) => `<tr><td class="jk-mono">${esc(e.name)}</td><td>${esc(e.method)}</td><td class="text-danger small">${esc(e.error)}</td><td>${esc(e.creation)}</td></tr>`).join('')}</tbody></table>` : `<p class="text-muted small mb-2">${__('No Master Sync Error Log entries found.')}</p>`}
				<table class="table table-bordered table-hover">
					<thead><tr><th>${__('Rename DocType')}</th><th>${__('Old -> New')}</th><th>${__('Status')}</th><th>${__('Error')}</th><th>${__('Created')}</th></tr></thead>
					<tbody>${renames.length ? renames.map((r) => `<tr><td>${esc(r.reference_doctype)}</td><td class="jk-mono">${esc(r.old_name)} -> ${esc(r.new_name)}</td><td><span class="${pillClass(r.status)}">${esc(r.status)}</span></td><td class="text-danger small">${esc(r.error_log || '—')}</td><td>${esc(r.creation)}</td></tr>`).join('') : `<tr><td colspan="5" class="text-center text-muted py-2">${__('No local rename logs.')}</td></tr>`}</tbody>
				</table>
			</div>
		`);
	}

	let filtersInitialized = false;
	function loadData() {
		frappe.call({
			method: 'jk_sync.sync.master_dashboard_api.get_branch_master_dashboard_data',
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
				renderStockLogs(data);
				renderApplyLogs(data);
				renderPollsInventoryErrors(data);
			},
		});
	}

	loadData();
	state.timer = setInterval(() => {
		if (state.autoRefresh && !document.hidden && frappe.get_route_str() === 'jk-branch-master-monitor') {
			loadData();
		}
	}, 10000);
	$(wrapper).on('remove', () => clearInterval(state.timer));
};
