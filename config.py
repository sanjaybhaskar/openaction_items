# =============================================================================
# common/config.py
# Central config — all placeholders marked with TODO
# =============================================================================

# ── Unity Catalog ─────────────────────────────────────────────────────────────
CATALOG   = "TODO_catalog"          # e.g. "main"
SCHEMA    = "TODO_schema"           # e.g. "ude_agent"

# Tables
INGESTED_TABLE  = f"{CATALOG}.{SCHEMA}.spotfire_ingested_data"
AUDIT_TABLE     = f"{CATALOG}.{SCHEMA}.pipeline_audit_log"

# ── Databricks Volume (Excel source) ─────────────────────────────────────────
VOLUME_PATH = "TODO_volume_path"    # e.g. "/Volumes/main/ude_agent/raw/export.xlsx"

# ── Email derivation ──────────────────────────────────────────────────────────
# The column in the Excel that holds the assignee's full name
ASSIGNED_NAME_COL = "TODO_assigned_name_column"   # e.g. "Assigned To"
EMAIL_DOMAIN      = "TODO_email_domain"            # e.g. "company.com"

# ── Approval gate ─────────────────────────────────────────────────────────────
ELENA_EMAIL       = "TODO_elena_email"             # e.g. "elena@company.com"

# How long (seconds) to wait for Elena's approval before timing out
APPROVAL_TIMEOUT_SECONDS = 86400   # 24 hours

# The approval webhook base URL — Databricks serving endpoint or external Flask app
# Task 2 embeds  <APPROVAL_WEBHOOK_BASE>/approve?run_id=<run_id>  in Elena's email
# Task 2 polls   <APPROVAL_WEBHOOK_BASE>/status?run_id=<run_id>   to check the flag
APPROVAL_WEBHOOK_BASE = "TODO_webhook_base_url"   # e.g. "https://your-app.azurewebsites.net"

# ── SMTP (Office 365 / Exchange) ──────────────────────────────────────────────
SMTP_HOST = "smtp.office365.com"
SMTP_PORT = 587

# Databricks Secret Scope name
SECRET_SCOPE = "TODO_secret_scope"   # e.g. "ude-agent-scope"

# Keys within the secret scope:
#   smtp-sender   → sender email address
#   smtp-password → sender account password / app password
#   approval-token → shared secret used to validate approve link clicks

# ── Pipeline run ID ───────────────────────────────────────────────────────────
# Injected at runtime via Databricks Job parameter {{job.run_id}}
# Access in notebook with:  dbutils.widgets.get("run_id")
