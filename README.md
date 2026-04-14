# UDE Agent — Setup & Deployment Guide

## Project structure

```
ude_agent/
├── common/
│   ├── config.py              ← All config & placeholders (edit first)
│   └── utils.py               ← Shared SMTP sender + audit logger
├── task1/
│   └── ingest_excel_data_to_table.py
├── task2/
│   ├── approval_gate.py       ← Sends preview to Elena, polls for approval
│   └── approval_webhook.py    ← Flask app Elena's approve link hits
├── task3/
│   └── send_ude_notifications.py
├── setup/
│   └── create_catalog_tables.sql
└── databricks_job.json        ← Import this into Databricks Jobs UI
```

---

## Step 1 — Fill in config.py TODOs

Open `common/config.py` and replace every `TODO_` value:

| Placeholder | Example value |
|---|---|
| `TODO_catalog` | `main` |
| `TODO_schema` | `ude_agent` |
| `TODO_volume_path` | `/Volumes/main/ude_agent/raw/export.xlsx` |
| `TODO_assigned_name_column` | `Assigned To` |
| `TODO_email_domain` | `company.com` |
| `TODO_elena_email` | `elena@company.com` |
| `TODO_webhook_base_url` | `https://your-app.azurewebsites.net` |
| `TODO_secret_scope` | `ude-agent-scope` |

---

## Step 2 — Create Databricks Secret Scope

```bash
databricks secrets create-scope --scope ude-agent-scope

databricks secrets put --scope ude-agent-scope --key smtp-sender
# → enter: your-sender@company.com

databricks secrets put --scope ude-agent-scope --key smtp-password
# → enter: your app password / O365 password

databricks secrets put --scope ude-agent-scope --key approval-token
# → enter: a long random string, e.g. openssl rand -hex 32
```

---

## Step 3 — Run the setup SQL

In a Databricks SQL editor or notebook, run:

```
setup/create_catalog_tables.sql
```

Replace `TODO_catalog` and `TODO_schema` with your real values first.

---

## Step 4 — Deploy the approval webhook

The webhook is a Flask app Elena's approval link points to.

**Option A — Azure App Service (recommended)**
```bash
cd task2/
pip install flask databricks-sdk gunicorn
gunicorn -w 2 -b 0.0.0.0:8080 approval_webhook:app
```

Set environment variables on the App Service:
```
APPROVAL_SECRET       = <same value as approval-token secret>
DATABRICKS_HOST       = https://adb-xxx.azuredatabricks.net
DATABRICKS_TOKEN      = <Databricks PAT>
DATABRICKS_WAREHOUSE_ID = <SQL warehouse ID>
CATALOG               = main
SCHEMA                = ude_agent
```

**Option B — Quick demo (local ngrok tunnel)**
```bash
pip install flask databricks-sdk
python task2/approval_webhook.py &
ngrok http 8080
# copy the https URL → set as APPROVAL_WEBHOOK_BASE in config.py
```

---

## Step 5 — Install cluster library

On your Databricks cluster, install:
- **Maven**: `com.crealytics:spark-excel_2.12:3.3.1`

---

## Step 6 — Upload repo to Databricks

Push this folder to a Git repo and connect it via Databricks Repos, or
upload notebooks manually. Update `TODO_repo_path` in each notebook.

---

## Step 7 — Import the Databricks Job

1. Go to Databricks → Workflows → Create Job → Import JSON
2. Paste `databricks_job.json`
3. Replace `TODO_cluster_id` and `TODO_repo_path` throughout
4. Set the cron schedule or run manually for the demo

---

## Approval flow (what Elena sees)

1. Task 1 runs → data ingested, `email_address` derived
2. Task 2 sends Elena an email with the recipient list and a green **Approve** button
3. Elena clicks the button → webhook sets `approval_status = APPROVED` in the audit table
4. Task 2 sees APPROVED via polling → exits cleanly
5. Task 3 runs → UDE notifications sent to all recipients
6. If Elena doesn't approve within 24h → pipeline times out, Task 3 never runs

---

## Customising the UDE email body

Edit `task3/send_ude_notifications.py` → `build_ude_email()`:
- Add your Excel column names from the ingested table
- Update the subject line
- Fill in the HTML table rows with your UDE fields
