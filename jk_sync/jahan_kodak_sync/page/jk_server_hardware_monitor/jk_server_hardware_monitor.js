frappe.pages['jk-server-hardware-monitor'].on_page_load = function (wrapper) {
	const page = frappe.ui.make_app_page({
		parent: wrapper,
		title: __('Server Hardware & Peak Monitor'),
		single_column: true,
	});

	const esc = (v) => frappe.utils.escape_html(v == null ? '' : String(v));
	const fmtUptime = (sec) => {
		const s = Math.max(0, Number(sec || 0));
		const d = Math.floor(s / 86400);
		const h = Math.floor((s % 86400) / 3600);
		const m = Math.floor((s % 3600) / 60);
		if (d > 0) return `${d}d ${h}h ${m}m`;
		if (h > 0) return `${h}h ${m}m`;
		return `${m}m`;
	};
	const fmtGb = (mb) => (Number(mb || 0) / 1024).toFixed(2);
	const pctColor = (pct, warn = 75, crit = 90) => {
		const v = Number(pct || 0);
		if (v >= crit) return '#dc2626';
		if (v >= warn) return '#f59e0b';
		return '#16a34a';
	};
	const pill = (text, cls) => `<span class="jk-hw-pill jk-hw-pill-${cls}">${esc(text)}</span>`;
	const healthCls = (s) => (s === 'HEALTHY' ? 'green' : s === 'DEGRADED' ? 'amber' : s === 'CRITICAL' ? 'red' : 'grey');

	const state = {
		filters: {
			time_range: '24h',
			role: '',
			node_name: '',
			from_date: '',
			to_date: '',
			page: 1,
			page_size: 25,
		},
		autoRefresh: true,
		timer: null,
		lastData: null,
	};

	const $root = $('<div class="jk-hw-dash"></div>').appendTo(page.main);
	const $hero = $('<div></div>').appendTo($root);
	const $filters = $('<div class="jk-hw-filters"></div>').appendTo($root);
	const $gauges = $('<div class="jk-hw-gauges"></div>').appendTo($root);
	const $peakStrip = $('<div class="jk-hw-sub-kpis"></div>').appendTo($root);
	const $cores = $('<div class="jk-hw-section"></div>').appendTo($root);
	const $charts = $('<div class="jk-hw-charts-grid"></div>').appendTo($root);
	const $heatmap = $('<div class="jk-hw-section"></div>').appendTo($root);
	const $split = $('<div class="jk-hw-split-grid"></div>').appendTo($root);
	const $history = $('<div class="jk-hw-section"></div>').appendTo($root);

	page.set_primary_action(__('Refresh'), () => loadData(), 'refresh');
	page.add_inner_button(__('Sample Now'), () => {
		frappe.call({
			method: 'jk_sync.sync.hardware_monitor.capture_hardware_sample_now',
			freeze: true,
			freeze_message: __('Capturing live hardware snapshot...'),
			callback: () => {
				frappe.show_alert({ message: __('Hardware snapshot saved'), indicator: 'green' });
				loadData();
			},
		});
	});
	page.add_inner_button(__('Export History CSV'), () => exportCsv());
	page.add_inner_button(__('Sync Monitor'), () => {
		const isCloud = state.lastData && state.lastData.live && state.lastData.live.role === 'CLOUD';
		frappe.set_route(isCloud ? 'jk-cloud-sync-monitor' : 'jk-branch-sync-monitor');
	});
	page.add_inner_button(__('Auto-Refresh: ON'), function () {
		state.autoRefresh = !state.autoRefresh;
		$(this).text(state.autoRefresh ? __('Auto-Refresh: ON') : __('Auto-Refresh: OFF'));
	});

	function exportCsv() {
		const items = (state.lastData && state.lastData.history && state.lastData.history.items) || [];
		if (!items.length) {
			frappe.msgprint(__('No historical samples loaded to export.'));
			return;
		}
		const cols = [
			'sampled_at', 'role', 'node_name', 'cpu_pct', 'iowait_pct', 'load_1m',
			'ram_used_mb', 'ram_total_mb', 'ram_pct', 'swap_pct',
			'disk_used_gb', 'disk_total_gb', 'disk_pct',
			'disk_read_kbps', 'disk_write_kbps', 'net_rx_kbps', 'net_tx_kbps',
			'db_connections', 'db_threads_running', 'redis_used_mb', 'sync_events_per_min',
		];
		const lines = [cols.join(',')];
		items.forEach((r) => {
			lines.push(cols.map((c) => `"${String(r[c] ?? '').replace(/"/g, '""')}"`).join(','));
		});
		const blob = new Blob([lines.join('\n')], { type: 'text/csv;charset=utf-8;' });
		const url = URL.createObjectURL(blob);
		const a = document.createElement('a');
		a.href = url;
		a.download = `jk_hardware_metrics_${state.filters.time_range || 'range'}.csv`;
		document.body.appendChild(a);
		a.click();
		document.body.removeChild(a);
		URL.revokeObjectURL(url);
	}

	function buildFilters(opts) {
		$filters.empty();
		const addSelect = (key, label, values) => {
			const $w = $(`<div><label class="text-muted small mb-1">${esc(label)}</label><select class="form-control input-xs"></select></div>`);
			const $s = $w.find('select');
			values.forEach((opt) => {
				const val = typeof opt === 'object' ? opt.value : opt;
				const txt = typeof opt === 'object' ? opt.label : opt;
				$('<option></option>').attr('value', val).text(txt).appendTo($s);
			});
			$s.val(state.filters[key] || '');
			$s.on('change', () => {
				state.filters[key] = $s.val();
				state.filters.page = 1;
				if (key === 'time_range' && $s.val() === 'custom') buildFilters(opts);
				loadData();
			});
			$w.appendTo($filters);
		};
		addSelect('time_range', __('Time Window'), [
			{ value: '15m', label: __('Last 15 Minutes') },
			{ value: '1h', label: __('Last 1 Hour') },
			{ value: '6h', label: __('Last 6 Hours') },
			{ value: '24h', label: __('Last 24 Hours') },
			{ value: '7d', label: __('Last 7 Days') },
			{ value: '30d', label: __('Last 30 Days') },
			{ value: 'all', label: __('All Retained') },
			{ value: 'custom', label: __('Custom Range') },
		]);
		addSelect('role', __('Node Role'), [
			{ value: '', label: __('All Roles') },
			{ value: 'CLOUD', label: 'CLOUD' },
			{ value: 'BRANCH', label: 'BRANCH' },
		]);
		addSelect('node_name', __('Host Node'), [
			{ value: '', label: __('All Hosts') },
			...((opts && opts.nodes) || []).map((n) => ({ value: n, label: n })),
		]);
		if (state.filters.time_range === 'custom') {
			['from_date', 'to_date'].forEach((k) => {
				const $w = $(`<div><label class="text-muted small mb-1">${esc(k === 'from_date' ? __('From') : __('To'))}</label><input type="datetime-local" class="form-control input-xs"></div>`);
				const $inp = $w.find('input').val(state.filters[k] || '');
				$inp.on('change', () => {
					state.filters[k] = ($inp.val() || '').replace('T', ' ');
					state.filters.page = 1;
					loadData();
				});
				$w.appendTo($filters);
			});
		}
	}

	function ringCard({ title, pct, mainText, subHtml, warn = 75, crit = 90 }) {
		const p = Math.max(0, Math.min(100, Number(pct || 0)));
		const radius = 29;
		const circ = 2 * Math.PI * radius;
		const offset = circ * (1 - p / 100);
		const color = pctColor(p, warn, crit);
		return `
			<div class="jk-hw-gauge-card">
				<div class="jk-hw-ring-wrap">
					<svg viewBox="0 0 74 74">
						<circle class="jk-hw-ring-bg" cx="37" cy="37" r="${radius}"></circle>
						<circle class="jk-hw-ring-fg" cx="37" cy="37" r="${radius}"
							stroke="${color}"
							stroke-dasharray="${circ.toFixed(2)}"
							stroke-dashoffset="${offset.toFixed(2)}"></circle>
					</svg>
					<div class="jk-hw-ring-center" style="color:${color}">${p.toFixed(0)}%</div>
				</div>
				<div class="jk-hw-gauge-meta">
					<div class="jk-hw-gauge-title">${esc(title)}</div>
					<div class="jk-hw-gauge-main">${esc(mainText)}</div>
					<div class="jk-hw-gauge-sub">${subHtml}</div>
				</div>
			</div>
		`;
	}

	function renderHero(data) {
		const h = data.overall_health || { status: 'UNKNOWN', reasons: [] };
		const lv = data.live || {};
		const db = lv.db || {};
		const rd = lv.redis || {};
		$hero.html(`
			<div class="jk-hw-hero status-${esc(h.status)}">
				<div>
					<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
						${pill(h.status, healthCls(h.status))}
						${pill(lv.role || 'NODE', lv.role === 'CLOUD' ? 'blue' : 'grey')}
						<strong>${esc(lv.node_name || 'localhost')}</strong>
						<span class="text-muted small">(${esc(lv.physical_cpus || '?')} Physical / ${esc(lv.logical_cpus || '?')} vCPU, ${fmtGb(lv.ram_total_mb)} GB RAM, ${esc(lv.disk_total_gb || 0)} GB SSD)</span>
					</div>
					<div class="text-muted small mt-2">${(h.reasons || []).map(esc).join(' • ')}</div>
				</div>
				<div class="text-right small">
					<div><strong>${__('OS Uptime')}:</strong> ${esc(fmtUptime(lv.boot_uptime_seconds))}</div>
					<div><strong>${__('MariaDB')}:</strong> ${esc(db.connections || 0)} conns (${esc(db.threads_running || 0)} active) • Hit ${esc(db.buffer_pool_hit_pct || 100)}%</div>
					<div><strong>${__('Redis')}:</strong> ${esc(rd.used_mb || 0)} MB (${esc(rd.clients || 0)} clients)</div>
					<div class="text-muted">${__('Checked')}: ${esc(data.checked_at || '-')}</div>
				</div>
			</div>
		`);
	}

	function renderGaugesAndPeaks(data) {
		const lv = data.live || {};
		const db = lv.db || {};
		const pk = data.peak_summary || {};
		const cpuPk = pk.cpu || {};
		const ramPk = pk.ram || {};
		const loadPk = pk.load_1m || {};
		const dbPk = pk.db_connections || {};
		const ioSum = (Number(lv.disk_read_kbps || 0) + Number(lv.disk_write_kbps || 0)).toFixed(1);
		const netSum = (Number(lv.net_rx_kbps || 0) + Number(lv.net_tx_kbps || 0)).toFixed(1);

		$gauges.html([
			ringCard({
				title: __('CPU Utilization'),
				pct: lv.cpu_pct,
				mainText: `${Number(lv.cpu_pct || 0).toFixed(1)}% (${lv.logical_cpus || 1} vCPU)`,
				subHtml: `IOwait: <b>${Number(lv.iowait_pct || 0).toFixed(1)}%</b> • Load: <b>${lv.load_1m} / ${lv.load_5m} / ${lv.load_15m}</b>`,
				warn: 75,
				crit: 90,
			}),
			ringCard({
				title: __('RAM Memory'),
				pct: lv.ram_pct,
				mainText: `${fmtGb(lv.ram_used_mb)} / ${fmtGb(lv.ram_total_mb)} GB`,
				subHtml: `Avail: <b>${fmtGb(lv.ram_avail_mb)} GB</b> • Cached: <b>${fmtGb(lv.ram_cached_mb)} GB</b>`,
				warn: 80,
				crit: 92,
			}),
			ringCard({
				title: __('SSD Storage'),
				pct: lv.disk_pct,
				mainText: `${Number(lv.disk_used_gb || 0).toFixed(1)} / ${Number(lv.disk_total_gb || 0).toFixed(1)} GB`,
				subHtml: `Free: <b>${Number(lv.disk_free_gb || 0).toFixed(1)} GB</b> • R/W: <b>${lv.disk_read_kbps}/${lv.disk_write_kbps} KB/s</b>`,
				warn: 78,
				crit: 90,
			}),
			ringCard({
				title: __('Swap & Network'),
				pct: lv.swap_pct,
				mainText: `Swap ${Number(lv.swap_pct || 0).toFixed(1)}%`,
				subHtml: `Net Rx/Tx: <b>${lv.net_rx_kbps}/${lv.net_tx_kbps} KB/s</b> • Sync/m: <b>${lv.sync_events_per_min || 0}</b>`,
				warn: 25,
				crit: 50,
			}),
		].join(''));

		const ph = data.peak_hour;
		const oh = data.off_peak_hour;
		$peakStrip.html(`
			<div class="jk-hw-mini-card">
				<div class="jk-hw-mini-label">${__('Peak CPU (Window)')}</div>
				<div class="jk-hw-mini-val" style="color:${pctColor(cpuPk.max, 75, 90)}">${Number(cpuPk.max || 0).toFixed(1)}%</div>
				<div class="jk-hw-mini-sub">Avg ${cpuPk.avg || 0}% • P95 ${cpuPk.p95 || 0}%<br>${esc(cpuPk.peak_at || 'No samples yet')}</div>
			</div>
			<div class="jk-hw-mini-card">
				<div class="jk-hw-mini-label">${__('Peak RAM (Window)')}</div>
				<div class="jk-hw-mini-val" style="color:${pctColor(ramPk.max, 80, 92)}">${Number(ramPk.max || 0).toFixed(1)}%</div>
				<div class="jk-hw-mini-sub">Min ${ramPk.min || 0}% • Avg ${ramPk.avg || 0}%<br>${esc(ramPk.peak_at || '-')}</div>
			</div>
			<div class="jk-hw-mini-card">
				<div class="jk-hw-mini-label">${__('Peak Load & DB Conns')}</div>
				<div class="jk-hw-mini-val">${Number(loadPk.max || 0).toFixed(2)} <span class="small text-muted">/ ${esc(dbPk.max || 0)} DB</span></div>
				<div class="jk-hw-mini-sub">Slow Queries: <b>${esc(db.slow_queries || 0)}</b> • DB Size: <b>${esc(db.db_size_mb || 0)} MB</b></div>
			</div>
			<div class="jk-hw-mini-card">
				<div class="jk-hw-mini-label">${__('Peak Hour (Busiest)')}</div>
				<div class="jk-hw-mini-val text-danger">${ph ? esc(ph.label) : '-'}</div>
				<div class="jk-hw-mini-sub">${ph ? `Avg CPU ${ph.avg_cpu}% (Max ${ph.max_cpu}%) • Sync ${ph.avg_sync_epm}/m` : __('Waiting for hourly samples')}</div>
			</div>
			<div class="jk-hw-mini-card">
				<div class="jk-hw-mini-label">${__('Off-Peak Hour (Quietest)')}</div>
				<div class="jk-hw-mini-val text-success">${oh ? esc(oh.label) : '-'}</div>
				<div class="jk-hw-mini-sub">${oh ? `Avg CPU ${oh.avg_cpu}% • RAM ${oh.avg_ram}% • Sync ${oh.avg_sync_epm}/m` : __('Waiting for hourly samples')}</div>
			</div>
			<div class="jk-hw-mini-card">
				<div class="jk-hw-mini-label">${__('Live I/O Throughput')}</div>
				<div class="jk-hw-mini-val">${ioSum} <span class="small text-muted">KB/s Disk</span></div>
				<div class="jk-hw-mini-sub">Network: <b>${netSum} KB/s</b> • Samples: <b>${esc(pk.sample_count || 0)}</b></div>
			</div>
		`);

		const cores = lv.per_core || [];
		if (cores.length) {
			$cores.show().html(`
				<div class="jk-hw-section-hdr">
					<span>${__('Per-Core Live CPU Distribution')} (${cores.length} ${__('Logical Cores')})</span>
					<span class="text-muted small">${__('User')}: ${Number(lv.user_pct || 0).toFixed(1)}% • ${__('System')}: ${Number(lv.system_pct || 0).toFixed(1)}% • ${__('IOwait')}: ${Number(lv.iowait_pct || 0).toFixed(1)}%</span>
				</div>
				<div class="jk-hw-cores">
					${cores.map((c, idx) => {
						const col = pctColor(c, 75, 90);
						return `
							<div class="jk-hw-core-box">
								<div style="display:flex;justify-content:space-between;font-size:11px;">
									<span class="text-muted">CPU ${idx}</span>
									<strong style="color:${col}">${Number(c).toFixed(0)}%</strong>
								</div>
								<div class="jk-hw-core-bar-bg">
									<div class="jk-hw-core-bar-fg" style="width:${Math.min(100, c)}%;background:${col}"></div>
								</div>
							</div>
						`;
					}).join('')}
				</div>
			`);
		} else {
			$cores.hide();
		}
	}

	function renderCharts(data) {
		$charts.empty();
		const s = data.series || [];
		if (!s.length) {
			$charts.html(`<div class="jk-hw-section text-muted">${__('No historical metrics recorded yet for this window. Click "Sample Now" or wait 60s for the scheduler snapshot.')}</div>`);
			return;
		}
		const labels = s.map((r) => r.label.slice(5, 16));
		const makeChart = (title, datasets, colors) => {
			const $card = $(`<div class="jk-hw-section"><div class="jk-hw-section-hdr"><span>${esc(title)}</span></div><div class="jk-hw-chart-box"></div></div>`).appendTo($charts);
			new frappe.Chart($card.find('.jk-hw-chart-box')[0], {
				data: { labels, datasets },
				type: 'line',
				height: 230,
				colors,
				lineOptions: { regionFill: 1, hideDots: labels.length > 35 },
				axisOptions: { xIsSeries: true },
			});
		};
		makeChart(
			__('CPU % (Avg & Peak) vs RAM %'),
			[
				{ name: __('Avg CPU %'), values: s.map((r) => r.avg_cpu) },
				{ name: __('Peak CPU %'), values: s.map((r) => r.max_cpu) },
				{ name: __('Avg RAM %'), values: s.map((r) => r.avg_ram) },
			],
			['#2563eb', '#dc2626', '#16a34a']
		);
		makeChart(
			__('Disk I/O & Network Throughput (KB/s)'),
			[
				{ name: __('Disk R+W KB/s'), values: s.map((r) => r.avg_disk_kbps) },
				{ name: __('Network Rx+Tx KB/s'), values: s.map((r) => r.avg_net_kbps) },
			],
			['#f59e0b', '#0891b2']
		);
		makeChart(
			__('Sync Events/Min vs System Load & DB Conns'),
			[
				{ name: __('Sync Events/Min'), values: s.map((r) => r.avg_sync_epm) },
				{ name: __('Load 1m'), values: s.map((r) => r.avg_load) },
				{ name: __('DB Conns'), values: s.map((r) => r.avg_db_conns) },
			],
			['#7c3aed', '#ea580c', '#0d9488']
		);
	}

	function renderHourlyHeatmap(data) {
		const hrs = data.hourly_profile || [];
		const bandLabel = {
			PEAK: __('PEAK'),
			ELEVATED: __('HIGH'),
			NORMAL: __('NORMAL'),
			OFF_PEAK: __('OFF-PEAK'),
			NO_DATA: __('NO DATA'),
		};
		$heatmap.html(`
			<div class="jk-hw-section-hdr">
				<span>${__('24-Hour Peak vs. Off-Peak Usage Profile')}</span>
				<span>
					${pill(__('PEAK'), 'red')} ${pill(__('ELEVATED'), 'amber')} ${pill(__('NORMAL'), 'blue')} ${pill(__('OFF-PEAK'), 'green')}
				</span>
			</div>
			<div class="jk-hw-heatmap">
				${hrs.map((h) => `
					<div class="jk-hw-hour-tile band-${esc(h.band)}">
						<div style="display:flex;justify-content:space-between;align-items:center;">
							<strong>${esc(h.label)}</strong>
							<span class="jk-hw-mono text-muted">${esc(bandLabel[h.band] || h.band)}</span>
						</div>
						<div style="font-size:12px;margin-top:4px;">CPU <b>${Number(h.avg_cpu || 0).toFixed(1)}%</b> <span class="text-muted">(${Number(h.max_cpu || 0).toFixed(0)}%)</span></div>
						<div class="text-muted" style="font-size:11px;">RAM ${Number(h.avg_ram || 0).toFixed(0)}% • Sync ${Number(h.avg_sync_epm || 0).toFixed(0)}/m</div>
					</div>
				`).join('')}
			</div>
		`);
	}

	function renderServicesAndStorage(data) {
		$split.empty();
		const svcs = data.services || [];
		const st = data.storage || {};
		const folders = st.folders || [];
		const tables = st.top_tables || [];

		$split.append(`
			<div class="jk-hw-section">
				<div class="jk-hw-section-hdr"><span>${__('Service & Worker RAM Footprint')}</span><span class="text-muted small">${__('Live OS Processes')}</span></div>
				<div class="jk-hw-table-wrap">
					<table class="table table-bordered table-condensed">
						<thead><tr><th>${__('Service')}</th><th>${__('Role')}</th><th>${__('Procs')}</th><th>${__('RSS (MB)')}</th><th>${__('% RAM')}</th></tr></thead>
						<tbody>
							${svcs.map((s) => `
								<tr>
									<td><strong>${esc(s.service)}</strong></td>
									<td class="text-muted">${esc(s.category)}</td>
									<td>${s.procs > 0 ? pill(s.procs, 'green') : pill('0', 'grey')}</td>
									<td class="jk-hw-mono">${esc(s.rss_mb)}</td>
									<td class="jk-hw-mono">${esc(s.ram_pct)}%</td>
								</tr>
							`).join('')}
						</tbody>
					</table>
				</div>
				<div class="jk-hw-section-hdr mt-3"><span>${__('Bench Folder Usage')}</span></div>
				<div class="jk-hw-table-wrap">
					<table class="table table-bordered table-condensed">
						<thead><tr><th>${__('Directory')}</th><th>${__('Size (MB)')}</th><th>${__('Files')}</th></tr></thead>
						<tbody>
							${folders.map((f) => `
								<tr>
									<td><strong>${esc(f.label)}</strong><div class="jk-hw-mono text-muted">${esc(f.path)}</div></td>
									<td class="jk-hw-mono">${esc(f.size_mb)}</td>
									<td class="jk-hw-mono">${esc(f.files)}${f.truncated ? '+' : ''}</td>
								</tr>
							`).join('')}
						</tbody>
					</table>
				</div>
			</div>
			<div class="jk-hw-section">
				<div class="jk-hw-section-hdr"><span>${__('Top 10 Largest MariaDB Tables')}</span><span class="text-muted small">${__('SSD Footprint')}</span></div>
				<div class="jk-hw-table-wrap">
					<table class="table table-bordered table-condensed">
						<thead><tr><th>${__('Table')}</th><th>${__('Rows (~)')}</th><th>${__('Data MB')}</th><th>${__('Index MB')}</th><th>${__('Total MB')}</th></tr></thead>
						<tbody>
							${tables.map((t) => `
								<tr>
									<td class="jk-hw-mono">${esc(t.table_name)}</td>
									<td class="jk-hw-mono">${esc(t.approx_rows)}</td>
									<td class="jk-hw-mono">${esc(t.data_mb)}</td>
									<td class="jk-hw-mono">${esc(t.index_mb)}</td>
									<td class="jk-hw-mono"><strong>${esc(t.total_mb)}</strong></td>
								</tr>
							`).join('')}
						</tbody>
					</table>
				</div>
			</div>
		`);
	}

	function renderHistory(data) {
		const hist = data.history || {};
		const rows = hist.items || [];
		$history.html(`
			<div class="jk-hw-section-hdr">
				<span>${__('Hardware Metrics History Log')} (${esc(hist.total || 0)} ${__('samples')})</span>
			</div>
			<div class="jk-hw-table-wrap">
				<table class="table table-bordered table-hover table-condensed">
					<thead>
						<tr>
							<th>${__('Sampled At')}</th>
							<th>${__('Role')}</th>
							<th>${__('CPU %')}</th>
							<th>${__('IOwait')}</th>
							<th>${__('Load 1m')}</th>
							<th>${__('RAM %')}</th>
							<th>${__('SSD %')}</th>
							<th>${__('Disk R/W KB/s')}</th>
							<th>${__('Net Rx/Tx KB/s')}</th>
							<th>${__('DB Conns')}</th>
							<th>${__('Sync/m')}</th>
						</tr>
					</thead>
					<tbody>
						${rows.length ? rows.map((r) => `
							<tr>
								<td class="jk-hw-mono">${esc(r.sampled_at)}</td>
								<td>${pill(r.role, r.role === 'CLOUD' ? 'blue' : 'grey')}</td>
								<td class="jk-hw-mono" style="color:${pctColor(r.cpu_pct, 75, 90)}"><b>${esc(r.cpu_pct)}%</b></td>
								<td class="jk-hw-mono">${esc(r.iowait_pct)}%</td>
								<td class="jk-hw-mono">${esc(r.load_1m)}</td>
								<td class="jk-hw-mono" style="color:${pctColor(r.ram_pct, 80, 92)}"><b>${esc(r.ram_pct)}%</b> (${fmtGb(r.ram_used_mb)}G)</td>
								<td class="jk-hw-mono">${esc(r.disk_pct)}% (${esc(r.disk_used_gb)}G)</td>
								<td class="jk-hw-mono">${esc(r.disk_read_kbps)} / ${esc(r.disk_write_kbps)}</td>
								<td class="jk-hw-mono">${esc(r.net_rx_kbps)} / ${esc(r.net_tx_kbps)}</td>
								<td class="jk-hw-mono">${esc(r.db_connections)} (${esc(r.db_threads_running)})</td>
								<td class="jk-hw-mono">${esc(r.sync_events_per_min)}</td>
							</tr>
						`).join('') : `<tr><td colspan="11" class="text-center text-muted">${__('No samples recorded for the selected filters yet.')}</td></tr>`}
					</tbody>
				</table>
			</div>
			<div class="jk-hw-pager">
				<span>${__('Page')} ${esc(hist.page || 1)} / ${esc(hist.total_pages || 1)}</span>
				<div>
					<button class="btn btn-xs btn-default jk-hw-prev" ${Number(hist.page || 1) <= 1 ? 'disabled' : ''}>${__('Prev')}</button>
					<button class="btn btn-xs btn-default jk-hw-next" ${Number(hist.page || 1) >= Number(hist.total_pages || 1) ? 'disabled' : ''}>${__('Next')}</button>
				</div>
			</div>
		`);
		$history.find('.jk-hw-prev').on('click', () => {
			if (state.filters.page > 1) {
				state.filters.page -= 1;
				loadData();
			}
		});
		$history.find('.jk-hw-next').on('click', () => {
			if (state.filters.page < Number(hist.total_pages || 1)) {
				state.filters.page += 1;
				loadData();
			}
		});
	}

	let filtersInitialized = false;
	function loadData() {
		frappe.call({
			method: 'jk_sync.sync.hardware_monitor.get_hardware_dashboard_data',
			args: { filters: state.filters },
			callback: (r) => {
				if (!r.message) return;
				state.lastData = r.message;
				if (!filtersInitialized) {
					buildFilters(r.message.filter_options);
					filtersInitialized = true;
				}
				renderHero(r.message);
				renderGaugesAndPeaks(r.message);
				renderCharts(r.message);
				renderHourlyHeatmap(r.message);
				renderServicesAndStorage(r.message);
				renderHistory(r.message);
			},
		});
	}

	loadData();
	state.timer = setInterval(() => {
		if (state.autoRefresh && frappe.get_route()[0] === 'jk-server-hardware-monitor') {
			loadData();
		}
	}, 15000);
};
