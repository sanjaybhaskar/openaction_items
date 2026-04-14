# =============================================================================
# common/utils.py
# Shared helpers: SMTP email sender, audit logger
# =============================================================================

import smtplib
import ssl
import time
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import Row
from common.config import (
    SMTP_HOST, SMTP_PORT, SECRET_SCOPE, AUDIT_TABLE
)


# ─────────────────────────────────────────────────────────────────────────────
# SMTP sender
# ─────────────────────────────────────────────────────────────────────────────

def get_smtp_credentials():
    """Read SMTP sender + password from Databricks Secret Scope."""
    sender   = dbutils.secrets.get(scope=SECRET_SCOPE, key="smtp-sender")
    password = dbutils.secrets.get(scope=SECRET_SCOPE, key="smtp-password")
    return sender, password


def send_email(to: str | list, subject: str, html_body: str, text_body: str = None):
    """
    Send an HTML email via Office 365 SMTP.

    Args:
        to:         Single address string or list of address strings.
        subject:    Email subject line.
        html_body:  HTML content of the email.
        text_body:  Plain-text fallback (auto-generated from subject if omitted).
    """
    sender, password = get_smtp_credentials()

    recipients = [to] if isinstance(to, str) else to
    text_body  = text_body or f"{subject}\n\nPlease view this email in an HTML-capable client."

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"]    = sender
    msg["To"]      = ", ".join(recipients)

    msg.attach(MIMEText(text_body, "plain"))
    msg.attach(MIMEText(html_body, "html"))

    context = ssl.create_default_context()
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
        server.ehlo()
        server.starttls(context=context)
        server.login(sender, password)
        server.sendmail(sender, recipients, msg.as_string())

    print(f"[email] Sent '{subject}' → {recipients}")


# ─────────────────────────────────────────────────────────────────────────────
# Audit logger
# ─────────────────────────────────────────────────────────────────────────────

def write_audit(run_id: str, task: str, status: str, details: dict = None):
    """
    Append a row to the Unity Catalog audit table.

    Schema:
        run_id       STRING
        task         STRING   -- 'task1' | 'task2_approval' | 'task3'
        status       STRING   -- 'STARTED' | 'PENDING' | 'APPROVED' | 'REJECTED'
                               | 'SUCCESS' | 'FAILED' | 'TIMEOUT'
        details      STRING   -- JSON blob of extra metadata
        updated_at   TIMESTAMP
    """
    import json
    spark = SparkSession.builder.getOrCreate()

    row = Row(
        run_id     = str(run_id),
        task       = task,
        status     = status,
        details    = json.dumps(details or {}),
        updated_at = datetime.utcnow()
    )

    df = spark.createDataFrame([row])
    df.write.format("delta").mode("append").saveAsTable(AUDIT_TABLE)
    print(f"[audit] run_id={run_id} task={task} status={status}")


def get_audit_status(run_id: str, task: str) -> str | None:
    """Return the latest status string for a given run_id + task, or None."""
    spark = SparkSession.builder.getOrCreate()
    df = spark.sql(f"""
        SELECT status
        FROM   {AUDIT_TABLE}
        WHERE  run_id = '{run_id}'
          AND  task   = '{task}'
        ORDER  BY updated_at DESC
        LIMIT  1
    """)
    rows = df.collect()
    return rows[0]["status"] if rows else None
