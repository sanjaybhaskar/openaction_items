# =============================================================================
# task1/ingest_excel_data_to_table.py
#
# Databricks Notebook — Task 1
#
# What it does:
#   1. Reads the Spotfire-exported Excel file from a Databricks Volume
#   2. Derives the email_address column from the assigned name column
#   3. Writes the enriched DataFrame to a Unity Catalog table
#   4. Logs run metadata to the audit table
#
# Cluster requirements:
#   Maven library: com.crealytics:spark-excel_2.12:3.3.1
# =============================================================================

# Databricks widgets — pass run_id from the Job parameter {{job.run_id}}
dbutils.widgets.text("run_id", "", "Job Run ID")
run_id = dbutils.widgets.get("run_id")

import sys
sys.path.insert(0, "/Workspace/Repos/TODO_repo_path")  # adjust to your repo path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from common.config import (
    VOLUME_PATH, ASSIGNED_NAME_COL, EMAIL_DOMAIN,
    INGESTED_TABLE, AUDIT_TABLE
)
from common.utils import write_audit

spark = SparkSession.builder.getOrCreate()

# ─────────────────────────────────────────────────────────────────────────────
# STEP 1 — Read Excel from Databricks Volume
# ─────────────────────────────────────────────────────────────────────────────
print(f"[task1] Reading Excel from: {VOLUME_PATH}")

write_audit(run_id, "task1", "STARTED", {"volume_path": VOLUME_PATH})

df_raw = (
    spark.read
    .format("com.crealytics.spark.excel")
    .option("header", True)
    .option("inferSchema", True)
    .option("dataAddress", "'Sheet1'!A1")   # TODO: adjust sheet name if needed
    .load(VOLUME_PATH)
)

print(f"[task1] Rows read: {df_raw.count()}")
print(f"[task1] Columns: {df_raw.columns}")


# ─────────────────────────────────────────────────────────────────────────────
# STEP 2 — Derive email_address from the assigned name column
#
# Transforms "John Smith" → "john.smith@company.com"
# Rules:
#   • Strip leading/trailing whitespace
#   • Lowercase the full name
#   • Replace internal spaces with "."
#   • Append the configured EMAIL_DOMAIN
#
# TODO: Adjust the transformation below if your name format differs
#       e.g. "Smith, John" → split on comma, reverse, join with dot
# ─────────────────────────────────────────────────────────────────────────────

def derive_email(name_col: str, domain: str):
    """
    PySpark column expression: 'First Last' → 'first.last@domain.com'
    Returns a Column expression.
    """
    return F.concat(
        F.regexp_replace(
            F.lower(F.trim(F.col(name_col))),
            r"\s+",        # replace one or more spaces
            "."
        ),
        F.lit(f"@{domain}")
    )

df_enriched = df_raw.withColumn(
    "email_address",
    derive_email(ASSIGNED_NAME_COL, EMAIL_DOMAIN)
)

# Validate: flag any rows where email derivation produced a null
null_email_count = df_enriched.filter(F.col("email_address").isNull()).count()
if null_email_count > 0:
    print(f"[task1] WARNING: {null_email_count} rows have null email_address — check {ASSIGNED_NAME_COL} column for blanks")

# Add pipeline metadata columns
df_final = (
    df_enriched
    .withColumn("_run_id",      F.lit(run_id))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.lit(VOLUME_PATH))
)


# ─────────────────────────────────────────────────────────────────────────────
# STEP 3 — Write enriched data to Unity Catalog table
# ─────────────────────────────────────────────────────────────────────────────
print(f"[task1] Writing to Unity Catalog table: {INGESTED_TABLE}")

(
    df_final.write
    .format("delta")
    .mode("overwrite")                  # overwrite on each run — change to
    .option("overwriteSchema", "true")  # "append" if you want history
    .saveAsTable(INGESTED_TABLE)
)

row_count = df_final.count()
print(f"[task1] Done — {row_count} rows written to {INGESTED_TABLE}")


# ─────────────────────────────────────────────────────────────────────────────
# STEP 4 — Audit log
# ─────────────────────────────────────────────────────────────────────────────
write_audit(run_id, "task1", "SUCCESS", {
    "volume_path":      VOLUME_PATH,
    "rows_ingested":    row_count,
    "null_email_count": null_email_count,
    "target_table":     INGESTED_TABLE,
})

print("[task1] Audit logged. Task 1 complete.")

# Return summary for Databricks Job UI
dbutils.notebook.exit(f"Task 1 SUCCESS | rows={row_count} | null_emails={null_email_count}")
