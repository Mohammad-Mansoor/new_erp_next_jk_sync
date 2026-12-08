// Copyright (c) 2026, Jahan Kodak and contributors
// ListView configuration for Branch Sync Outbox: status indicators, bulk safe retry, and CSV/XLSX export.

const OUTBOX_STATUS_COLORS = {
	PROCESSED: 'green',
	SUCCESS: 'green',
	PENDING: 'blue',
	SENDING: 'cyan',
	PROCESSING: 'cyan',
	SENT_AWAITING_PROCESSING: 'light-blue',
	RETRY_SEND: 'orange',
	RETRYABLE_FAILED: 'orange',
	BLOCKED_CLOUD: 'yellow',
	PERMANENT_FAILED: 'red',
	DEAD_LETTER_CLOUD: 'red',
};

function _currentListFilters(listview) {
	const out = {};
	(listview.filter_area ? listview.filter_area.get() : []).forEach((f) => {
		if (Array.isArray(f) && f.length >= 4 && f[0] === 'Branch Sync Outbox') {
			out[f[1]] = [f[2], f[3]];
		}
	});
	return out;
}

frappe.listview_settings['Branch Sync Outbox'] = {
	add_fields: ['status', 'cloud_status', 'branch_id', 'seq_id', 'error_category'],
	get_indicator(doc) {
		const st = doc.status || 'PENDING';
		const color = OUTBOX_STATUS_COLORS[st] || 'grey';
		return [__(st), color, 'status,=,' + st];
	},
	onload(listview) {
		listview.page.add_action_item(__('Bulk Safe Retry'), function () {
			const selected = listview.get_checked_items();
			if (!selected.length) {
				frappe.msgprint(__('Select at least one Outbox record first.'));
				return;
			}
			const cloudSide = selected.filter((d) =>
				['DEAD_LETTER_CLOUD', 'BLOCKED_CLOUD'].includes(d.status)
			);
			const localRetryable = selected.filter(
				(d) => !['DEAD_LETTER_CLOUD', 'BLOCKED_CLOUD'].includes(d.status)
			);
			if (cloudSide.length && !localRetryable.length) {
				frappe.msgprint({
					title: __('Cloud-Side Action Required'),
					indicator: 'orange',
					message: __(
						'Selected records are in DEAD_LETTER_CLOUD / BLOCKED_CLOUD. Resending from local Outbox will not reprocess Cloud Inbox events; fix the error and reopen them in Branch Sync Inbox on Cloud first.'
					),
				});
				return;
			}
			const fields = [];
			if (cloudSide.length) {
				fields.push({
					fieldtype: 'HTML',
					options: `<p class="text-warning">${__(
						'{0} selected DEAD_LETTER_CLOUD/BLOCKED_CLOUD row(s) will be skipped because they must be reopened in Cloud Branch Sync Inbox, not resent locally.',
						[cloudSide.length]
					)}</p>`,
				});
			}
			fields.push({
				fieldtype: 'Small Text',
				fieldname: 'reason',
				label: __('Retry Reason'),
				reqd: 1,
				default: 'Bulk operator retry from Outbox list',
			});
			frappe.prompt(
				fields,
				function (values) {
					frappe.call({
						method: 'jk_sync.sync.retry_ops.bulk_retry_outbox_events',
						args: {
							names: JSON.stringify(localRetryable.map((d) => d.name)),
							reason: values.reason,
							allow_dead_letter: 0,
							allow_blocked: 0,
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
				__('Bulk Safe Retry Outbox'),
				__('Execute Retry')
			);
		});

		listview.page.add_menu_item(__('Export Filtered Logs (CSV)'), function () {
			const checked = listview.get_checked_items(true);
			open_url_post('/api/method/jk_sync.sync.retry_ops.download_sync_logs', {
				doctype: 'Branch Sync Outbox',
				names: checked.length ? JSON.stringify(checked) : '',
				filters: checked.length ? '' : JSON.stringify(_currentListFilters(listview)),
				file_format: 'csv',
			});
		});

		listview.page.add_menu_item(__('Export Filtered Logs (Excel .xlsx)'), function () {
			const checked = listview.get_checked_items(true);
			open_url_post('/api/method/jk_sync.sync.retry_ops.download_sync_logs', {
				doctype: 'Branch Sync Outbox',
				names: checked.length ? JSON.stringify(checked) : '',
				filters: checked.length ? '' : JSON.stringify(_currentListFilters(listview)),
				file_format: 'xlsx',
			});
		});

		listview.page.add_inner_button(__('Branch Sync Monitor'), function () {
			frappe.set_route('jk-branch-sync-monitor');
		});
	},
};
