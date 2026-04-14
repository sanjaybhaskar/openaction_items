# UDE Agent — Databricks Notebooks

Automated pipeline that reads a Spotfire-exported Excel file from a Databricks Volume, derives recipient email addresses, sends a preview to Elena for approval, then broadcasts UDE notifications using an Outlook `.msg` file as the email content.

---

## Notebook overview

| Notebook | Job task | Purpose |
|---|---|---|
| `setup_create_catalog_tables.ipynb` | Run once | Creates Unity Catalog schema and audit table |
| `task1_ingest_excel_to_table.ipynb` | Task 1 | Reads `.xlsx` from Volume, derives `email_address`, writes to catalog |
| `task2_approval_gate.ipynb` | Task 2a | Emails Elena a preview with recipient list and approval SQL, writes `PENDING` |
| `task2b_poll_approval.ipynb` | Task 2b | Polls catalog audit table every 60s until Elena approves or rejects |
| `task3_send_ude_notifications.ipynb` | Task 3 | Reads `.msg` from Volume, sends content to all recipients |
| `databricks_job_file_arrival.json` | — | Databricks Job definition with File Arrival trigger |

> `config.ipynb` and `utils.ipynb` are **not used directly** — their content is inlined into each task notebook so they work correctly in a Job context without `%run` issues.

---

## Pipeline flow

```
New .xlsx lands in Volume
        ↓
  Task 1 — ingest_excel_data_to_table
  • Reads .xlsx from Volume
  • Derives email_address from assigned name column
  • Writes enriched data to Unity Catalog table
  • Logs to audit table
        ↓
  Task 2a — approval_gate_send_preview
  • Loads recipient list from catalog table
  • Emails Elena a preview with recipient list
  • Includes approval SQL in the email body
  • Writes PENDING to audit table
  • Exits immediately
        ↓
  Task 2b — poll_approval
  • Polls catalog audit table every 60 seconds
  • Waits for Elena to run the approval SQL
  • APPROVED → unblocks Task 3
  • REJECTED or TIMEOUT → raises exception, pipeline halts
        ↓
  Task 3 — send_ude_notifications
  • Verifies APPROVED status
  • Reads .msg file from Volume
  • Sends msg subject + body to all recipients
  • Logs send outcomes to audit table
```

---

## First-time setup

### 1. Fill in config values

Every task notebook has a **Config** cell at the top. Update all `TODO_` values:

| Placeholder | Description | Example |
|---|---|---|
| `TODO_catalog` | Unity Catalog name | `main` |
| `TODO_schema` | Schema name | `ude_agent` |
| `TODO_volume_path` | Volume folder path | `/Volumes/main/ude_agent/raw` |
| `TODO_msg_filename` | Outlook .msg filename | `ude_notification.msg` |
| `TODO_assigned_name_column` | Excel column with full names | `Assigned Full Name` |
| `TODO_email_domain` | Email domain for derivation | `company.com` |
| `TODO_elena_email` | Elena's email address | `elena@company.com` |
| `TODO_secret_scope` | Databricks Secret Scope name | `ude-agent-scope` |

> You need to update the Config cell in **each** of the 4 task notebooks (task1, task2a, task2b, task3).

### 2. Create Databricks Secret Scope

```bash
databricks secrets create-scope --scope ude-agent-scope

# SMTP sender address
databricks secrets put --scope ude-agent-scope --key smtp-sender

# SMTP password / Office 365 app password
databricks secrets put --scope ude-agent-scope --key smtp-password
```

### 3. Run the setup notebook

Open `setup_create_catalog_tables.ipynb` and run all cells once.  
This creates the Unity Catalog schema and `pipeline_audit_log` table.

### 4. Install cluster library

On your Databricks cluster, install the spark-excel Maven library:

```
com.crealytics:spark-excel_2.12:3.3.1
```

Go to: **Cluster → Libraries → Install New → Maven → Coordinates**

### 5. Upload files to the Volume

Place these files in your Databricks Volume folder (`VOLUME_PATH`):

- `spotfire_export.xlsx` — the Spotfire-exported Excel file
- `ude_notification.msg` — the Outlook .msg file whose content will be emailed

### 6. Import notebooks into Databricks

1. Go to **Workspace** → your target folder
2. Click the dropdown → **Import**
3. Upload each `.ipynb` file
4. Keep all notebooks in the **same folder**

### 7. Create the Databricks Job

1. Go to **Workflows** → **Create Job** → **Import JSON**
2. Paste the contents of `databricks_job_file_arrival.json`
3. Replace `TODO_cluster_id` and `TODO_repo_path` with your values
4. Set the **File Arrival** trigger path to your Volume folder:
   ```
   /Volumes/TODO_catalog/TODO_schema/TODO_volume
   ```
5. Add the job parameter for Task 1:
   ```
   triggered_file_path = {{job.trigger.file_arrival.files[0]}}
   ```

---

## How approval works

1. Task 2a sends Elena an email with the recipient list and this SQL snippet:

```sql
INSERT INTO TODO_catalog.TODO_schema.pipeline_audit_log
  (run_id, task, status, details, updated_at)
VALUES
  ('<run_id>', 'task2_approval', 'APPROVED', '{"source":"manual"}', current_timestamp())
```

2. Elena (or you) pastes the SQL into a **Databricks SQL editor** and runs it
3. Task 2b sees `APPROVED` within 60 seconds and unblocks Task 3
4. To **reject**, use `'REJECTED'` instead of `'APPROVED'`
5. If no decision is made within **24 hours**, the pipeline times out automatically

---

## Email derivation logic

The `email_address` column is derived from the assigned name column using this rule:

```
"John Smith"       →  john.smith@company.com
"Laura van den Berg" →  laura.van.den.berg@company.com
```

If your name format is different (e.g. `"Smith, John"`), update the `derive_email()` function in the **Step 2** cell of `task1_ingest_excel_to_table.ipynb`.

---

## Audit table

Every step writes to the `pipeline_audit_log` Unity Catalog table. Query it anytime:

```sql
SELECT * FROM TODO_catalog.TODO_schema.pipeline_audit_log
ORDER BY updated_at DESC
```

| `task` value | Written by |
|---|---|
| `task1` | Task 1 (STARTED, SUCCESS) |
| `task2_approval` | Task 2a (PENDING) and Task 2b (APPROVED / REJECTED / TIMEOUT) |
| `task2b_poll` | Task 2b (final decision) |
| `task3` | Task 3 (STARTED, SUCCESS, PARTIAL, ABORTED) |

---

## Troubleshooting

**Excel not reading correctly**  
Check `dataAddress` in Task 1 Step 1 — update `'Sheet1'!A1` to match your actual sheet name.

**email_address is null for some rows**  
The assigned name column has blank values. Check the source Excel and the column name set in `ASSIGNED_NAME_COL`.

**SMTP authentication error**  
Verify `smtp-sender` and `smtp-password` in the Secret Scope. For Office 365, you may need an app password if MFA is enabled.

**Task 2b times out before Elena approves**  
Increase `APPROVAL_TIMEOUT_SECONDS` in the Config cell (default is 86400 = 24 hours).

**`.msg` file not found**  
Ensure the file is uploaded to the Volume folder at `VOLUME_PATH/MSG_FILENAME` and that `MSG_FILENAME` matches exactly including case.
