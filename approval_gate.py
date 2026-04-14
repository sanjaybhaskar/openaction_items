# =============================================================================
# task2/approval_gate.py
#
# Databricks Notebook — Task 2
#
# What it does:
#   1. Reads the enriched Unity Catalog table from Task 1
#   2. Composes a preview email showing the recipient list
#   3. Sends the preview to Elena with an approve/reject link
#   4. Polls the approval webhook until Elena approves, rejects, or timeout hits
#   5. Writes final approval_status to the audit table
#   6. Raises an exception on rejection/timeout so Task 3 never runs
#
# Depends on: approval_webhook.py running at APPROVAL_WEBHOOK_BASE
# =============================================================================

dbutils.widgets.text("run_id", "", "Job Run ID")
run_id = dbutils.widgets.get("run_id")

import sys, time, hashlib, hmac, requests
sys.path.insert(0, "/Workspace/Repos/TODO_repo_path")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from common.config import (
    INGESTED_TABLE, AUDIT_TABLE,
    ELENA_EMAIL, APPROVAL_WEBHOOK_BASE,
    APPROVAL_TIMEOUT_SECONDS, SECRET_SCOPE
)
from common.utils import write_audit, send_email, get_audit_status

spark = SparkSession.builder.getOrCreate()

POLL_INTERVAL_SECONDS = 30   # check approval status every 30 seconds


# ─────────────────────────────────────────────────────────────────────────────
# STEP 1 — Load recipient list from Task 1's catalog table
# ─────────────────────────────────────────────────────────────────────────────
print(f"[task2] Loading recipient list from: {INGESTED_TABLE}")

df = spark.sql(f"""
    SELECT *
    FROM   {INGESTED_TABLE}
    WHERE  _run_id = '{run_id}'
""")

recipients = df.select("email_address").dropna().distinct().collect()
recipient_emails = [r["email_address"] for r in recipients]
total_count = len(recipient_emails)

print(f"[task2] {total_count} unique recipients found")

if total_count == 0:
    write_audit(run_id, "task2_approval", "FAILED", {"reason": "No recipients found in ingested table"})
    raise Exception("Task 2 aborted: no recipients found — check Task 1 output")


# ─────────────────────────────────────────────────────────────────────────────
# STEP 2 — Generate HMAC approval token
# ─────────────────────────────────────────────────────────────────────────────
approval_secret = dbutils.secrets.get(scope=SECRET_SCOPE, key="approval-token")

approval_token = hmac.new(
    approval_secret.encode(),
    run_id.encode(),
    hashlib.sha256
).hexdigest()

approve_url = f"{APPROVAL_WEBHOOK_BASE}/approve?run_id={run_id}&token={approval_token}"


# ─────────────────────────────────────────────────────────────────────────────
# STEP 3 — Build and send the preview email to Elena
# ─────────────────────────────────────────────────────────────────────────────
recipient_rows_html = "".join(
    f"<tr><td style='padding:6px 12px;border-bottom:1px solid #eee'>{i+1}</td>"
    f"<td style='padding:6px 12px;border-bottom:1px solid #eee'>{email}</td></tr>"
    for i, email in enumerate(recipient_emails[:50])   # preview first 50
)
truncation_note = (
    f"<p style='color:#888;font-size:12px'>... and {total_count - 50} more recipients not shown above.</p>"
    if total_count > 50 else ""
)

html_body = f"""
<div style="font-family:Arial,sans-serif;max-width:680px;margin:0 auto">
  <div style="background:#1F3864;padding:24px 32px">
    <h1 style="color:#fff;margin:0;font-size:22px">UDE Notification — Approval Required</h1>
  </div>
  <div style="padding:24px 32px;background:#f8f8f8">
    <p>Hi Elena,</p>
    <p>The UDE agent has completed data ingestion and is ready to send notifications.
       Please review the recipient list below and approve or reject this run.</p>

    <table style="border-collapse:collapse;width:100%;margin:16px 0;background:#fff">
      <thead>
        <tr style="background:#2E75B6">
          <th style="padding:8px 12px;color:#fff;text-align:left">#</th>
          <th style="padding:8px 12px;color:#fff;text-align:left">Email address</th>
        </tr>
      </thead>
      <tbody>
        {recipient_rows_html}
      </tbody>
    </table>
    {truncation_note}

    <p><strong>Total recipients:</strong> {total_count}</p>
    <p><strong>Pipeline run ID:</strong> {run_id}</p>

    <div style="margin:32px 0;text-align:center">
      <a href="{approve_url}"
         style="background:#1D9E75;color:#fff;padding:14px 36px;border-radius:6px;
                text-decoration:none;font-size:16px;font-weight:bold;display:inline-block">
        Approve &amp; Send Notifications
      </a>
    </div>

    <p style="color:#888;font-size:12px">
      If you did not expect this email, please ignore it. This link expires in 24 hours.
      Once approved, notifications will be dispatched immediately to all recipients above.
    </p>
  </div>
  <div style="background:#1F3864;padding:12px 32px">
    <p style="color:#aaa;font-size:11px;margin:0">UDE Agent — Automated Pipeline | Internal use only</p>
  </div>
</div>
"""

print(f"[task2] Sending preview email to Elena: {ELENA_EMAIL}")
send_email(
    to       = ELENA_EMAIL,
    subject  = f"[ACTION REQUIRED] UDE Notifications — {total_count} recipients — Run {run_id}",
    html_body= html_body,
)

write_audit(run_id, "task2_approval", "PENDING", {
    "recipient_count": total_count,
    "preview_sent_to": ELENA_EMAIL,
    "approve_url":     approve_url,
})
print(f"[task2] Preview sent. Polling for approval every {POLL_INTERVAL_SECONDS}s ...")


# ─────────────────────────────────────────────────────────────────────────────
# STEP 4 — Poll webhook until APPROVED / REJECTED / timeout
# ─────────────────────────────────────────────────────────────────────────────
status_url  = f"{APPROVAL_WEBHOOK_BASE}/status?run_id={run_id}"
deadline    = time.time() + APPROVAL_TIMEOUT_SECONDS
final_status = None

while time.time() < deadline:
    try:
        resp = requests.get(status_url, timeout=10)
        resp.raise_for_status()
        current_status = resp.json().get("status", "PENDING")
    except Exception as e:
        print(f"[task2] Webhook poll error (will retry): {e}")
        current_status = "PENDING"

    print(f"[task2] Approval status: {current_status}")

    if current_status == "APPROVED":
        final_status = "APPROVED"
        break
    elif current_status == "REJECTED":
        final_status = "REJECTED"
        break

    time.sleep(POLL_INTERVAL_SECONDS)
else:
    final_status = "TIMEOUT"


# ─────────────────────────────────────────────────────────────────────────────
# STEP 5 — Log outcome and proceed or halt
# ─────────────────────────────────────────────────────────────────────────────
write_audit(run_id, "task2_approval", final_status, {
    "recipient_count": total_count,
    "decision_by":     ELENA_EMAIL,
})

if final_status == "APPROVED":
    print("[task2] APPROVED — Task 3 will now run.")
    dbutils.notebook.exit(f"Task 2 APPROVED | recipients={total_count}")

elif final_status == "REJECTED":
    msg = "Task 2: Elena rejected this run. Notifications will NOT be sent."
    print(f"[task2] REJECTED — {msg}")
    raise Exception(msg)

else:
    msg = f"Task 2: Approval timed out after {APPROVAL_TIMEOUT_SECONDS}s. Notifications will NOT be sent."
    print(f"[task2] TIMEOUT — {msg}")
    raise Exception(msg)
