// Copyright (c) 2026, Jahan Kodak and contributors
// Safe operator actions, readable history rendering, and exports for Branch Sync Inbox.

const _INBOX_RETRYABLE_STATUSES = [
	'STAGE2_RETRY_WAIT',
	'STAGE3_RETRY_WAIT',
	'FAILED',
	'DEAD_LETTER',
	'STAGE2_PROCESSING',
	'STAGE3_PROCESSING',
];

function _escapeInboxHtml(value) {
	return frappe.utils.escape_html(String(value == null ? '' : value));
}

function _renderInboxErrorHistorySummary(frm) {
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
			const at = _escapeInboxHtml(e.ts || e.at || '');
			const action = _escapeInboxHtml(e.action || e.stage || '');
			const cat = _escapeInboxHtml(e.error_category || e.category || '');
			const actor = _escapeInboxHtml(e.actor || '');
			const transition =
				e.prev_status || e.new_status
					? ` (${_escapeInboxHtml(e.prev_status || '')} → ${_escapeInboxHtml(e.new_status || '')})`
					: '';
			const sum = _escapeInboxHtml(e.summary || '');
			const meta = [action, cat, actor].filter(Boolean).join(' / ');
			return `<li><b>${at}</b> [${meta}]${transition}: ${sum}</li>`;
		});
		frm.set_df_property(
			'error_history',
			'description',
			`<ul style="margin:4px 0;padding-left:18px;">${lines.join('')}</ul>`
		);
	} catch (_e) {
		// Leave readable as plain JSON/text if truncated.
	}
}

frappe.ui.form.on('Branch Sync Inbox', {
	refresh(frm) {
		_renderInboxErrorHistorySummary(frm);

		if (frm.is_new()) {
			return;
		}

		if (_INBOX_RETRYABLE_STATUSES.includes(frm.doc.status)) {
			const isDlq = frm.doc.status === 'DEAD_LETTER';
			frm.add_custom_button(isDlq ? __('Reopen Dead Letter') : __('Safe Retry'), function () {
				const fields = [
					{
						fieldtype: 'Small Text',
						fieldname: 'reason',
						label: __('Retry Reason'),
						reqd: 1,
						default: isDlq ? 'Manual DEAD_LETTER reopen from Inbox form' : 'Manual operator retry from Inbox form',
					},
				];
				if (isDlq) {
					fields.push({
						fieldtype: 'Check',
						fieldname: 'allow_dead_letter',
						label: __('Confirm explicit DEAD_LETTER reopen (System Manager only)'),
						reqd: 1,
						default: 0,
					});
				}
				frappe.prompt(
					fields,
					function (values) {
						frappe.call({
							method: 'jk_sync.sync.retry_ops.bulk_retry_inbox_events',
							args: {
								names: JSON.stringify([frm.doc.name]),
								reason: values.reason,
								allow_dead_letter: values.allow_dead_letter ? 1 : 0,
							},
							callback(r) {
								const msg = r.message || {};
								const res = (msg.results || [])[0] || {};
								if (res.status === 'QUEUED') {
									frappe.show_alert({
										message: __('Inbox event safely queued ({0})', [_escapeInboxHtml(res.new_status || '')]),
										indicator: 'green',
									});
									frm.reload_doc();
								} else {
									frappe.msgprint({
										title: __('Retry Rejected'),
										indicator: 'orange',
										message: __('Reason: {0}', [_escapeInboxHtml(res.reason || 'UNKNOWN')]),
									});
								}
							},
						});
					},
					__('Confirm Inbox Retry'),
					__('Queue Retry')
				);
			});
		}

		frm.add_custom_button(__('Export CSV'), function () {
			open_url_post('/api/method/jk_sync.sync.retry_ops.download_sync_logs', {
				doctype: 'Branch Sync Inbox',
				names: JSON.stringify([frm.doc.name]),
				file_format: 'csv',
			});
		}, __('Export'));

		frm.add_custom_button(__('Export Excel (.xlsx)'), function () {
			open_url_post('/api/method/jk_sync.sync.retry_ops.download_sync_logs', {
				doctype: 'Branch Sync Inbox',
				names: JSON.stringify([frm.doc.name]),
				file_format: 'xlsx',
			});
		}, __('Export'));
	},
});
