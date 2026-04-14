# =============================================================================
# task3/send_ude_notifications.py
#
# Databricks Notebook — Task 3
#
# What it does:
#   1. Verifies approval_status = APPROVED before doing anything
#   2. Reads full recipient list from the Unity Catalog table
#   3. Sends a personalised UDE notification to each recipient
#   4. Logs per-recipient send status to the audit table
#
# This notebook is only reached when Task 2 exits cleanly (APPROVED).
# The guard check at the top is a belt-and-braces safety net.
# =============================================================================

dbutils.widgets.text("run_id", "", "Job Run ID")
run_id = dbutils.widgets.get("run_id")

import sys
sys.path.insert(0, "/Workspace/Repos/TODO_repo_path")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from common.config import (
    INGESTED_TABLE, AUDIT_TABLE, SECRET_SCOPE
)
from common.utils import write_audit, send_email, get_audit_status

spark = SparkSession.builder.getOrCreate()


# ─────────────────────────────────────────────────────────────────────────────
# STEP 1 — Safety guard: only proceed if APPROVED
# ─────────────────────────────────────────────────────────────────────────────
approval_status = get_audit_status(run_id, "task2_approval")
print(f"[task3] Approval status check: {approval_status}")

if approval_status != "APPROVED":
    msg = f"Task 3 aborted: approval_status is '{approval_status}', expected 'APPROVED'."
    write_audit(run_id, "task3", "ABORTED", {"reason": msg})
    raise Exception(msg)


# ─────────────────────────────────────────────────────────────────────────────
# STEP 2 — Load enriched recipient data from Unity Catalog
# ─────────────────────────────────────────────────────────────────────────────
print(f"[task3] Loading recipients from: {INGESTED_TABLE}")

df = spark.sql(f"""
    SELECT *
    FROM   {INGESTED_TABLE}
    WHERE  _run_id = '{run_id}'
      AND  email_address IS NOT NULL
""")

rows = df.collect()
total = len(rows)
print(f"[task3] Sending notifications to {total} recipients ...")

write_audit(run_id, "task3", "STARTED", {"recipient_count": total})


# ─────────────────────────────────────────────────────────────────────────────
# STEP 3 — Build email template
# Replace the TODO sections with your actual UDE notification content
# ─────────────────────────────────────────────────────────────────────────────

def build_ude_email(row) -> tuple[str, str]:
    """
    Build the subject and HTML body for a single recipient.

    Args:
        row: A PySpark Row from the ingested table.

    Returns:
        (subject, html_body) tuple.

    TODO: Customise the email content below to match your actual UDE fields.
          The row object gives you access to all columns from the Excel/catalog table.
          Example: row["Project_Name"], row["Due_Date"], row["Priority"]
    """
    # ── Personalisation ───────────────────────────────────────────────────────
    recipient_name  = row["{ASSIGNED_NAME_COL}"]   # TODO: replace with actual col name
    # example_field1 = row["TODO_field1"]
    # example_field2 = row["TODO_field2"]

    subject = f"UDE Notification — Action Required"  # TODO: customise subject

    html_body = f"""
<div style="font-family:Arial,sans-serif;max-width:680px;margin:0 auto">
  <div style="background:#1F3864;padding:24px 32px">
    <h1 style="color:#fff;margin:0;font-size:20px">UDE Notification</h1>
  </div>
  <div style="padding:24px 32px;background:#f8f8f8">
    <p>Hi {recipient_name},</p>

    <!-- TODO: Replace the content below with your actual UDE notification body -->
    <p>This is an automated UDE notification for your reference.</p>

    <table style="border-collapse:collapse;width:100%;background:#fff;margin:16px 0">
      <tr style="background:#2E75B6">
        <th style="padding:8px 12px;color:#fff;text-align:left">Field</th>
        <th style="padding:8px 12px;color:#fff;text-align:left">Value</th>
      </tr>
      <!-- TODO: Add rows for each UDE field you want to include -->
      <!--
      <tr>
        <td style="padding:8px 12px;border-bottom:1px solid #eee">Project</td>
        <td style="padding:8px 12px;border-bottom:1px solid #eee">{example_field1}</td>
      </tr>
      -->
    </table>

    <p>Please take the necessary action at your earliest convenience.</p>
    <p>If you have questions, contact your team lead.</p>
  </div>
  <div style="background:#1F3864;padding:12px 32px">
    <p style="color:#aaa;font-size:11px;margin:0">
      UDE Agent — Automated Pipeline | Internal use only | Run ID: {run_id}
    </p>
  </div>
</div>
"""
    return subject, html_body


# ─────────────────────────────────────────────────────────────────────────────
# STEP 4 — Send per-recipient, log each outcome
# ─────────────────────────────────────────────────────────────────────────────
sent_ok  = 0
sent_err = 0
errors   = []

for row in rows:
    email = row["email_address"]
    try:
        subject, html_body = build_ude_email(row)
        send_email(to=email, subject=subject, html_body=html_body)
        sent_ok += 1
    except Exception as e:
        err_msg = str(e)
        print(f"[task3] ERROR sending to {email}: {err_msg}")
        errors.append({"email": email, "error": err_msg})
        sent_err += 1

print(f"[task3] Send complete — success: {sent_ok}, failed: {sent_err}")


# ─────────────────────────────────────────────────────────────────────────────
# STEP 5 — Final audit log
# ─────────────────────────────────────────────────────────────────────────────
final_status = "SUCCESS" if sent_err == 0 else "PARTIAL"

write_audit(run_id, "task3", final_status, {
    "total_recipients": total,
    "sent_ok":          sent_ok,
    "sent_err":         sent_err,
    "errors":           errors[:20],   # cap to avoid huge audit rows
})

if sent_err > 0:
    print(f"[task3] WARNING: {sent_err} emails failed. Check audit table for details.")

dbutils.notebook.exit(
    f"Task 3 {final_status} | sent={sent_ok} | failed={sent_err}"
)
