// Copyright (c) 2026, Jahan Kodak and contributors
// ListView configuration for Branch Sync Inbox: status indicators, bulk safe retry, and CSV/XLSX export.

const INBOX_STATUS_COLORS = {
	PROCESSED: 'green',
	STAGE2_DONE: 'light-blue',
	RECEIVED: 'blue',
	STAGE2_PROCESSING: 'cyan',
	STAGE3_PROCESSING: 'cyan',
	PROCESSING: 'cyan',
	STAGE2_RETRY_WAIT: 'orange',
	STAGE3_RETRY_WAIT: 'orange',
	RETRY_WAIT: 'orange',
	BLOCKED_BY_DEPENDENCY: 'yellow',
	DEPENDENCY_WAIT: 'yellow',
	FAILED: 'red',
	DEAD_LETTER: 'red',
};

function _currentInboxListFilters(listview) {
	const out = {};
	(listview.filter_area ? listview.filter_area.get() : []).forEach((f) => {
		if (Array.isArray(f) && f.length >= 4 && f[0] === 'Branch Sync Inbox') {
			out[f[1]] = [f[2], f[3]];
		}
	});
	return out;
}

frappe.listview_settings['Branch Sync Inbox'] = {
	add_fields: ['status', 'failed_stage', 'branch_id', 'branch_seq_id', 'error_category'],
	get_indicator(doc) {
		const st = doc.status || 'RECEIVED';
		const color = INBOX_STATUS_COLORS[st] || 'grey';
		return [__(st), color, 'status,=,' + st];
	},
	onload(listview) {
		listview.page.add_action_item(__('Bulk Safe Retry'), function () {
			const selected = listview.get_checked_items();
			if (!selected.length) {
				frappe.msgprint(__('Select at least one Inbox record first.'));
				return;
			}
			const hasDlq = selected.some((d) => d.status === 'DEAD_LETTER');
			const fields = [
				{
					fieldtype: 'Small Text',
					fieldname: 'reason',
					label: __('Retry Reason'),
					reqd: 1,
					default: 'Bulk operator retry from Inbox list',
				},
			];
			if (hasDlq) {
				fields.push({
					fieldtype: 'Check',
					fieldname: 'allow_dead_letter',
					label: __('Explicitly reopen DEAD_LETTER records (System Manager only)'),
					default: 0,
				});
			}
			frappe.prompt(
				fields,
				function (values) {
					frappe.call({
						method: 'jk_sync.sync.retry_ops.bulk_retry_inbox_events',
						args: {
							names: JSON.stringify(selected.map((d) => d.name)),
							reason: values.reason,
							allow_dead_letter: values.allow_dead_letter ? 1 : 0,
						},
						callback(r) {
							const summary = (r.message && r.message.summary) || {};
							frappe.msgprint({
								title: __('Bulk Retry Result'),
								indicator: summary.queued > 0 ? 'green' : 'orange',
								message: __('Requested: {0} | Queued: {1} | Rejected: {2}', [
									summary.requested || 0,
									summary.queued || 0,
									summary.rejected || 0,
								]),
							});
							listview.refresh();
						},
					});
				},
				__('Bulk Safe Retry Inbox'),
				__('Execute Retry')
			);
		});

		listview.page.add_menu_item(__('Export Filtered Logs (CSV)'), function () {
			const checked = listview.get_checked_items(true);
			open_url_post('/api/method/jk_sync.sync.retry_ops.download_sync_logs', {
				doctype: 'Branch Sync Inbox',
				names: checked.length ? JSON.stringify(checked) : '',
				filters: checked.length ? '' : JSON.stringify(_currentInboxListFilters(listview)),
				file_format: 'csv',
			});
		});

		listview.page.add_menu_item(__('Export Filtered Logs (Excel .xlsx)'), function () {
			const checked = listview.get_checked_items(true);
			open_url_post('/api/method/jk_sync.sync.retry_ops.download_sync_logs', {
				doctype: 'Branch Sync Inbox',
				names: checked.length ? JSON.stringify(checked) : '',
				filters: checked.length ? '' : JSON.stringify(_currentInboxListFilters(listview)),
				file_format: 'xlsx',
			});
		});

		listview.page.add_inner_button(__('Cloud Sync Monitor'), function () {
			frappe.set_route('jk-cloud-sync-monitor');
		});
	},
};
