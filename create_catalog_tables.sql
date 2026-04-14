-- =============================================================================
-- setup/create_catalog_tables.sql
--
-- Run this once in a Databricks SQL editor or notebook before the first job run
-- Replace TODO_catalog and TODO_schema with your actual values
-- =============================================================================

-- ── Create schema if it doesn't exist ────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS TODO_catalog.TODO_schema;

-- ── Audit / approval log table ───────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS TODO_catalog.TODO_schema.pipeline_audit_log (
    run_id      STRING      NOT NULL COMMENT 'Databricks Job run ID',
    task        STRING      NOT NULL COMMENT 'task1 | task2_approval | task3',
    status      STRING      NOT NULL COMMENT 'STARTED | PENDING | APPROVED | REJECTED | TIMEOUT | SUCCESS | FAILED | PARTIAL | ABORTED',
    details     STRING               COMMENT 'JSON blob with extra metadata',
    updated_at  TIMESTAMP   NOT NULL COMMENT 'UTC timestamp of this log entry'
)
USING DELTA
COMMENT 'UDE Agent pipeline audit and approval log'
TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = 'true');

-- ── Ingested data table (created dynamically by Task 1, schema from Excel) ───
-- Task 1 creates this via df.write.saveAsTable() with overwriteSchema=true.
-- The columns below are the ones Task 1 always adds — your Excel columns
-- will also appear after the first run.
--
-- Uncomment and customise if you want to pre-create it with a fixed schema:
--
-- CREATE TABLE IF NOT EXISTS TODO_catalog.TODO_schema.spotfire_ingested_data (
--     TODO_col1      STRING,
--     TODO_col2      STRING,
--     -- ... add your Excel columns here ...
--     email_address  STRING    COMMENT 'Derived from assigned name column',
--     _run_id        STRING    COMMENT 'Pipeline run ID that ingested this row',
--     _ingested_at   TIMESTAMP COMMENT 'Ingestion timestamp (UTC)',
--     _source_file   STRING    COMMENT 'Volume path of the source Excel file'
-- )
-- USING DELTA
-- COMMENT 'Spotfire-exported data enriched with derived email_address';

-- ── Verify ────────────────────────────────────────────────────────────────────
SHOW TABLES IN TODO_catalog.TODO_schema;
