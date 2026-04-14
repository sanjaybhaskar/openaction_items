# =============================================================================
# task2/approval_webhook.py
#
# Lightweight Flask app — deploy this as:
#   • Azure App Service  (recommended for Office 365 environments)
#   • Databricks Model Serving endpoint
#   • Any always-on Python web server your org allows
#
# Two endpoints:
#   GET /approve?run_id=<id>&token=<token>  → Elena clicks this in her email
#   GET /status?run_id=<id>                 → Task 2 polls this to check approval
#
# Approval state is stored in the Unity Catalog audit table so it survives
# restarts. The token prevents unauthorised approvals.
#
# Install:  pip install flask databricks-sdk
# Run:      flask --app approval_webhook run --host 0.0.0.0 --port 8080
# =============================================================================

import os
import hashlib
import hmac
from flask import Flask, request, jsonify, abort
from databricks.sdk import WorkspaceClient

app = Flask(__name__)

# ── Config (set as environment variables on the host) ──────────────────────
APPROVAL_SECRET = os.environ["APPROVAL_SECRET"]   # must match smtp-approval-token in Secret Scope
DATABRICKS_HOST = os.environ["DATABRICKS_HOST"]   # e.g. https://adb-xxx.azuredatabricks.net
DATABRICKS_TOKEN= os.environ["DATABRICKS_TOKEN"]  # PAT for writing back to Unity Catalog
CATALOG         = os.environ.get("CATALOG", "TODO_catalog")
SCHEMA          = os.environ.get("SCHEMA",  "TODO_schema")
AUDIT_TABLE     = f"{CATALOG}.{SCHEMA}.pipeline_audit_log"


def _verify_token(run_id: str, token: str) -> bool:
    """HMAC-SHA256 token = HMAC(secret, run_id). Prevents forged approval links."""
    expected = hmac.new(
        APPROVAL_SECRET.encode(),
        run_id.encode(),
        hashlib.sha256
    ).hexdigest()
    return hmac.compare_digest(expected, token)


def _write_approval_status(run_id: str, status: str):
    """Write approval status back to Unity Catalog via Databricks SQL."""
    from databricks.sdk import WorkspaceClient
    from datetime import datetime

    w = WorkspaceClient(host=DATABRICKS_HOST, token=DATABRICKS_TOKEN)

    statement = f"""
        INSERT INTO {AUDIT_TABLE} (run_id, task, status, details, updated_at)
        VALUES (
            '{run_id}',
            'task2_approval',
            '{status}',
            '{{"source": "webhook"}}',
            '{datetime.utcnow().isoformat()}'
        )
    """
    w.statement_execution.execute_statement(
        warehouse_id=os.environ["DATABRICKS_WAREHOUSE_ID"],
        statement=statement
    )


def _get_approval_status(run_id: str) -> str | None:
    """Query Unity Catalog for the latest approval status."""
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient(host=DATABRICKS_HOST, token=DATABRICKS_TOKEN)

    result = w.statement_execution.execute_statement(
        warehouse_id=os.environ["DATABRICKS_WAREHOUSE_ID"],
        statement=f"""
            SELECT status FROM {AUDIT_TABLE}
            WHERE  run_id = '{run_id}'
              AND  task   = 'task2_approval'
            ORDER  BY updated_at DESC
            LIMIT  1
        """
    )
    rows = result.result.data_array if result.result else []
    return rows[0][0] if rows else None


# ─────────────────────────────────────────────────────────────────────────────
# GET /approve?run_id=xxx&token=yyy
# Elena clicks this link from her email
# ─────────────────────────────────────────────────────────────────────────────
@app.route("/approve", methods=["GET"])
def approve():
    run_id = request.args.get("run_id", "")
    token  = request.args.get("token",  "")

    if not run_id or not token:
        abort(400, "Missing run_id or token")

    if not _verify_token(run_id, token):
        abort(403, "Invalid token")

    current = _get_approval_status(run_id)
    if current == "APPROVED":
        return "<h2>Already approved. The UDE notifications are on their way!</h2>", 200

    _write_approval_status(run_id, "APPROVED")

    return """
        <h2 style="font-family:Arial;color:#1F3864">
            Approved! UDE notifications will now be sent to all recipients.
        </h2>
        <p style="font-family:Arial;color:#555">You can close this tab.</p>
    """, 200


# ─────────────────────────────────────────────────────────────────────────────
# GET /status?run_id=xxx
# Task 2 polls this every N seconds to check if Elena has approved
# ─────────────────────────────────────────────────────────────────────────────
@app.route("/status", methods=["GET"])
def status():
    run_id = request.args.get("run_id", "")
    if not run_id:
        abort(400, "Missing run_id")

    current = _get_approval_status(run_id)
    return jsonify({"run_id": run_id, "status": current or "PENDING"})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, debug=False)
