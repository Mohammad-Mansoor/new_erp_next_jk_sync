// Copyright (c) 2026, Jahan Kodak and contributors
// ListView configuration for Local Stock Sync Log: status badges, retry action, and dashboard link.

const LOCAL_STOCK_COLORS = {
	PROCESSED: 'green',
	PROCESSING: 'cyan',
	FAILED: 'red',
};

frappe.listview_settings['Local Stock Sync Log'] = {
	add_fields: ['status', 'item_code', 'warehouse', 'stock_entry', 'retry_count'],
	get_indicator(doc) {
		const st = doc.status || 'PROCESSING';
		return [__(st), LOCAL_STOCK_COLORS[st] || 'grey', `status,=,${st}`];
	},
	onload(listview) {
		listview.page.add_action_item(__('Retry Failed Stock Sync'), function () {
			const selected = listview.get_checked_items(true);
			frappe.call({
				method: 'jk_sync.sync.master_data.retry_local_failed_stock_deltas',
				args: { names: JSON.stringify(selected || []) },
				freeze: true,
				callback() {
					frappe.show_alert({ message: __('Triggered stock/master sync retry.'), indicator: 'green' });
					listview.refresh();
				},
			});
		});

		listview.page.add_inner_button(__('Branch Master Monitor'), function () {
			frappe.set_route('jk-branch-master-monitor');
		});
	},
};
