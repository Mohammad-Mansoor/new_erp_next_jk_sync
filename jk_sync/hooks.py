app_name = "jk_sync"
app_title = "Jahan Kodak Sync"
app_publisher = "Jahan Kodak"
app_description = "Offline POS Sync Application"
app_email = "admin@jahankodak.com"
app_license = "mit"

# Apps
# ------------------

# required_apps = []

fixtures = [
	{
		"dt": "Custom Field",
		"or_filters": [
			["module", "=", "Jahan Kodak Sync"],
			[
				"name",
				"in",
				[
					"Customer-customer_sync_id",
					"User-branch_id",
					"Warehouse-branch_id",
					"POS Invoice-custom_pos_opening_entry",
				],
			],
		],
	},
	"Client Script",
	"Server Script",
	{
		"dt": "Property Setter",
		"filters": [
			["module", "=", "Jahan Kodak Sync"],
		],
	},
	"Custom DocPerm",
	"Print Format",
]

# Each item in the list will be shown as an app in the apps page
# add_to_apps_screen = [
# 	{
# 		"name": "jk_sync",
# 		"logo": "/assets/jk_sync/logo.png",
# 		"title": "Jahan Kodak Sync",
# 		"route": "/jk_sync",
# 		"has_permission": "jk_sync.api.permission.has_app_permission"
# 	}
# ]

# Includes in <head>
# ------------------

# include js, css files in header of desk.html
# app_include_css = "/assets/jk_sync/css/jk_sync.css"
# app_include_js = "/assets/jk_sync/js/jk_sync.js"

# include js, css files in header of web template
# web_include_css = "/assets/jk_sync/css/jk_sync.css"
# web_include_js = "/assets/jk_sync/js/jk_sync.js"

# include custom scss in every website theme (without file extension ".scss")
# website_theme_scss = "jk_sync/public/scss/website"

# include js, css files in header of web form
# webform_include_js = {"doctype": "public/js/doctype.js"}
# webform_include_css = {"doctype": "public/css/doctype.css"}

# include js in page
# page_js = {"page" : "public/js/file.js"}

# include js in doctype views
# doctype_js = {"doctype" : "public/js/doctype.js"}
# doctype_list_js = {"doctype" : "public/js/doctype_list.js"}
# doctype_tree_js = {"doctype" : "public/js/doctype_tree.js"}
# doctype_calendar_js = {"doctype" : "public/js/doctype_calendar.js"}

# Svg Icons
# ------------------
# include app icons in desk
# app_include_icons = "jk_sync/public/icons.svg"

# Home Pages
# ----------

# application home page (will override Website Settings)
# home_page = "login"

# website user home page (by Role)
# role_home_page = {
# 	"Role": "home_page"
# }

# Generators
# ----------

# automatically create page for each record of this doctype
# website_generators = ["Web Page"]

# Jinja
# ----------

# add methods and filters to jinja environment
# jinja = {
# 	"methods": "jk_sync.utils.jinja_methods",
# 	"filters": "jk_sync.utils.jinja_filters"
# }

# Installation
# ------------

# before_install = "jk_sync.install.before_install"
after_install = "jk_sync.install.after_install"
after_migrate = "jk_sync.install.after_migrate"


# Uninstallation
# ------------

# before_uninstall = "jk_sync.uninstall.before_uninstall"
# after_uninstall = "jk_sync.uninstall.after_uninstall"

# Integration Setup
# ------------------
# To set up dependencies/integrations with other apps
# Name of the app being installed is passed as an argument

# before_app_install = "jk_sync.utils.before_app_install"
# after_app_install = "jk_sync.utils.after_app_install"

# Integration Cleanup
# -------------------
# To clean up dependencies/integrations with other apps
# Name of the app being uninstalled is passed as an argument

# before_app_uninstall = "jk_sync.utils.before_app_uninstall"
# after_app_uninstall = "jk_sync.utils.after_app_uninstall"

# Desk Notifications
# ------------------
# See frappe.core.notifications.get_notification_config

# notification_config = "jk_sync.notifications.get_notification_config"

# Permissions
# -----------
# Permissions evaluated in scripted ways

# permission_query_conditions = {
# 	"Event": "frappe.desk.doctype.event.event.get_permission_query_conditions",
# }
#
# has_permission = {
# 	"Event": "frappe.desk.doctype.event.event.has_permission",
# }

# DocType Class
# ---------------
# Override standard doctype classes

# override_doctype_class = {
# 	"ToDo": "custom_app.overrides.CustomToDo"
# }

# Document Events
# ---------------
# Hook on document methods and events

doc_events = {
	"*": {
		"after_rename": "jk_sync.sync.master_data.log_master_data_rename"
	},
	"Customer": {
		"before_rename": "jk_sync.sync.master_data.customer_before_rename"
	},
	"Stock Ledger Entry": {
		"after_insert": "jk_sync.sync.stock.log_stock_ledger_entry"
	},
	"POS Invoice": {
		"autoname": "jk_sync.sync.events.autoname_with_branch",
		"before_validate": "jk_sync.sync.validators.validate_pos_single_warehouse_on_bypass_submit",
		"validate": "jk_sync.sync.validators.validate_pos_single_warehouse",
		"before_submit": "jk_sync.sync.validators.validate_pos_single_warehouse",
		"on_submit": "jk_sync.sync.events.on_pos_invoice_submit"
	},
	"POS Exchange": {
		"autoname": "jk_sync.sync.events.autoname_with_branch",
		"on_submit": "jk_sync.sync.events.on_pos_exchange_submit"
	},
	"POS Opening Entry": {
		"autoname": "jk_sync.sync.events.autoname_with_branch",
		"on_submit": "jk_sync.sync.events.on_pos_opening_submit"
	},
	"POS Closing Entry": {
		"autoname": "jk_sync.sync.events.autoname_with_branch",
		"on_submit": "jk_sync.sync.events.on_pos_closing_submit"
	}
}

scheduler_events = {
	"cron": {
		"* * * * *": [
			"jk_sync.sync.outbox.process_outbox",
			"jk_sync.sync.outbox.scheduled_poll_status_feedback",
			"jk_sync.sync.master_data.poll_master_data",
			"jk_sync.sync.stage2_worker.scheduled_stage2_fallback",
			"jk_sync.sync.stage3_worker.scheduled_stage3_fallback",
			"jk_sync.sync.heartbeat.collect_monitoring_snapshot",
			"jk_sync.sync.hardware_monitor.collect_hardware_snapshot",
		],
		"*/5 * * * *": [
			"jk_sync.sync.monitoring.scheduled_health_check",
		],
		"0 * * * *": [
			"jk_sync.sync.retention.scheduled_retention_cleanup",
			"jk_sync.sync.hardware_monitor.prune_old_hardware_metrics",
		],
	}
}
# 		"on_update": "method",
# 		"on_cancel": "method",
# 		"on_trash": "method"
# 	}
# }

# Scheduled Tasks
# ---------------

# scheduler_events = {
# 	"all": [
# 		"jk_sync.tasks.all"
# 	],
# 	"daily": [
# 		"jk_sync.tasks.daily"
# 	],
# 	"hourly": [
# 		"jk_sync.tasks.hourly"
# 	],
# 	"weekly": [
# 		"jk_sync.tasks.weekly"
# 	],
# 	"monthly": [
# 		"jk_sync.tasks.monthly"
# 	],
# }

# Testing
# -------

# before_tests = "jk_sync.install.before_tests"

# Overriding Methods
# ------------------------------
#
# override_whitelisted_methods = {
# 	"frappe.desk.doctype.event.event.get_events": "jk_sync.event.get_events"
# }
#
# each overriding function accepts a `data` argument;
# generated from the base implementation of the doctype dashboard,
# along with any modifications made in other Frappe apps
# override_doctype_dashboards = {
# 	"Task": "jk_sync.task.get_dashboard_data"
# }

# exempt linked doctypes from being automatically cancelled
#
# auto_cancel_exempted_doctypes = ["Auto Repeat"]

# Ignore links to specified DocTypes when deleting documents
# -----------------------------------------------------------

# ignore_links_on_delete = ["Communication", "ToDo"]

# Request Events
# ----------------
# before_request = ["jk_sync.utils.before_request"]
# after_request = ["jk_sync.utils.after_request"]

# Job Events
# ----------
# before_job = ["jk_sync.utils.before_job"]
# after_job = ["jk_sync.utils.after_job"]

# User Data Protection
# --------------------

# user_data_fields = [
# 	{
# 		"doctype": "{doctype_1}",
# 		"filter_by": "{filter_by}",
# 		"redact_fields": ["{field_1}", "{field_2}"],
# 		"partial": 1,
# 	},
# 	{
# 		"doctype": "{doctype_2}",
# 		"filter_by": "{filter_by}",
# 		"partial": 1,
# 	},
# 	{
# 		"doctype": "{doctype_3}",
# 		"strict": False,
# 	},
# 	{
# 		"doctype": "{doctype_4}"
# 	}
# ]

# Authentication and authorization
# --------------------------------

# auth_hooks = [
# 	"jk_sync.auth.validate"
# ]

# Automatically update python controller files with type annotations for this app.
# export_python_type_annotations = True

# default_log_clearing_doctypes = {
# 	"Logging DocType Name": 30  # days to retain logs
# }

# Translation
# ------------
# List of apps whose translatable strings should be excluded from this app's translations.
# ignore_translatable_strings_from = []

