// Copyright (c) 2026, Jahan Kodak and contributors
// ListView configuration for Cloud Stock Sync Log: status badges, reset-to-pending retry, and dashboard link.

const CLOUD_STOCK_COLORS = {
	ACKNOWLEDGED: 'green',
	FETCHED: 'orange',
	PENDING: 'blue',
	FAILED: 'red',
};

frappe.listview_settings['Cloud Stock Sync Log'] = {
	add_fields: ['sync_status', 'is_synced', 'branch_id', 'item_code', 'warehouse'],
	get_indicator(doc) {
		const st = doc.sync_status || (doc.is_synced ? 'ACKNOWLEDGED' : 'PENDING');
		return [__(st), CLOUD_STOCK_COLORS[st] || 'grey', `sync_status,=,${st}`];
	},
	onload(listview) {
		listview.page.add_action_item(__('Reset to Pending (Retry)'), function () {
			const selected = listview.get_checked_items(true);
			if (!selected.length) {
				frappe.msgprint(__('Select at least one Cloud Stock Sync Log record first.'));
				return;
			}
			frappe.call({
				method: 'jk_sync.sync.master_data.reset_failed_cloud_stock_logs',
				args: { names: JSON.stringify(selected) },
				callback(r) {
					const upd = (r.message && r.message.updated) || 0;
					frappe.show_alert({ message: __('Reset {0} record(s) to PENDING.', [upd]), indicator: 'green' });
					listview.refresh();
				},
			});
		});

		listview.page.add_inner_button(__('Cloud Master Monitor'), function () {
			frappe.set_route('jk-cloud-master-monitor');
		});
	},
};
