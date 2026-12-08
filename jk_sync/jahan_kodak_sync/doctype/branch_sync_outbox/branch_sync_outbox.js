// Copyright (c) 2026, Jahan Kodak and contributors
// Safe operator actions, readable history rendering, and exports for Branch Sync Outbox.

const _OUTBOX_RETRYABLE_STATUSES = [
	'RETRY_SEND',
	'RETRYABLE_FAILED',
	'PERMANENT_FAILED',
	'SENDING',
	'PROCESSING',
];

const _OUTBOX_CLOUD_ACTION_STATUSES = ['DEAD_LETTER_CLOUD', 'BLOCKED_CLOUD'];

function _escapeHtml(value) {
	return frappe.utils.escape_html(String(value == null ? '' : value));
}

function _renderErrorHistorySummary(frm) {
	if (!frm.fields_dict || !frm.fields_dict.error_history) {
		return;
	}
	const raw = frm.doc.error_history;
	if (!raw) {
		frm.set_df_property('error_history', 'description', __('No error attempts recorded yet.'));
		return;
	}
	try {
		const entries = JSON.parse(raw);
		if (!Array.isArray(entries) || entries.length === 0) {
			return;
		}
		const lines = entries.slice(-5).reverse().map((e) => {
			const at = _escapeHtml(e.ts || e.at || '');
			const action = _escapeHtml(e.action || e.stage || '');
			const cat = _escapeHtml(e.error_category || e.category || '');
			const actor = _escapeHtml(e.actor || '');
			const transition =
				e.prev_status || e.new_status
					? ` (${_escapeHtml(e.prev_status || '')} → ${_escapeHtml(e.new_status || '')})`
					: '';
			const sum = _escapeHtml(e.summary || '');
			const meta = [action, cat, actor].filter(Boolean).join(' / ');
			return `<li><b>${at}</b> [${meta}]${transition}: ${sum}</li>`;
		});
		frm.set_df_property(
			'error_history',
			'description',
			`<ul style="margin:4px 0;padding-left:18px;">${lines.join('')}</ul>`
		);
	} catch (_e) {
		// Leave field readable as raw text if truncated/legacy.
	}
}

frappe.ui.form.on('Branch Sync Outbox', {
	refresh(frm) {
		_renderErrorHistorySummary(frm);

		if (frm.is_new()) {
			return;
		}

		if (_OUTBOX_CLOUD_ACTION_STATUSES.includes(frm.doc.status)) {
			const msg =
				frm.doc.status === 'DEAD_LETTER_CLOUD'
					? __(
							'This event dead-lettered on Cloud after Stage 1 delivery. Resending locally will not reprocess it; resolve the underlying issue on Cloud and reopen the corresponding Branch Sync Inbox record on Cloud.'
						)
					: __(
							'This event is blocked by an upstream failure on Cloud. Resolve and reopen the upstream Branch Sync Inbox record on Cloud first.'
						);
			frm.dashboard.set_headline_alert(msg, frm.doc.status === 'DEAD_LETTER_CLOUD' ? 'red' : 'orange');
		} else if (_OUTBOX_RETRYABLE_STATUSES.includes(frm.doc.status)) {
			frm.add_custom_button(__('Safe Retry'), function () {
				const fields = [
					{
						fieldtype: 'Small Text',
						fieldname: 'reason',
						label: __('Retry Reason'),
						reqd: 1,
						default: 'Manual operator retry from Outbox form',
					},
				];
				frappe.prompt(
					fields,
					function (values) {
						frappe.call({
							method: 'jk_sync.sync.retry_ops.bulk_retry_outbox_events',
							args: {
								names: JSON.stringify([frm.doc.name]),
								reason: values.reason,
								allow_dead_letter: 0,
								allow_blocked: 0,
							},
							callback(r) {
								const msg = r.message || {};
								const res = (msg.results || [])[0] || {};
								if (res.status === 'QUEUED') {
									frappe.show_alert({
										message: __('Outbox event safely queued for retry'),
										indicator: 'green',
									});
									frm.reload_doc();
								} else {
									frappe.msgprint({
										title: __('Retry Rejected'),
										indicator: 'orange',
										message: __('Reason: {0}', [_escapeHtml(res.reason || 'UNKNOWN')]),
									});
								}
							},
						});
					},
					__('Confirm Safe Retry'),
					__('Queue Retry')
				);
			});
		}

		frm.add_custom_button(__('Export CSV'), function () {
			open_url_post('/api/method/jk_sync.sync.retry_ops.download_sync_logs', {
				doctype: 'Branch Sync Outbox',
				names: JSON.stringify([frm.doc.name]),
				file_format: 'csv',
			});
		}, __('Export'));

		frm.add_custom_button(__('Export Excel (.xlsx)'), function () {
			open_url_post('/api/method/jk_sync.sync.retry_ops.download_sync_logs', {
				doctype: 'Branch Sync Outbox',
				names: JSON.stringify([frm.doc.name]),
				file_format: 'xlsx',
			});
		}, __('Export'));
	},
});
