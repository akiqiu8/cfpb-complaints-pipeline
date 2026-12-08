-- =====================================================================
-- Raw-layer objects for the CFPB complaints pipeline.
-- Executed by include/scripts/cfpb_pipeline.py (and the Airflow
-- `create_tables` task) AFTER `CREATE DATABASE IF NOT EXISTS` + `USE DATABASE`.
-- Every statement is idempotent (IF NOT EXISTS), so it is safe to run on every DAG run.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS RAW;        -- written by Python (extract & load)
CREATE SCHEMA IF NOT EXISTS ANALYTICS;  -- written by dbt

-- Raw complaints exactly as returned by the CFPB API (all VARCHAR; typing happens in dbt staging).
CREATE TABLE IF NOT EXISTS RAW.RAW_COMPLAINTS (
    complaint_id            VARCHAR NOT NULL,
    date_received           VARCHAR,
    date_sent_to_company    VARCHAR,
    product                 VARCHAR,
    sub_product             VARCHAR,
    issue                   VARCHAR,
    sub_issue               VARCHAR,
    company                 VARCHAR,
    state                   VARCHAR,
    zip_code                VARCHAR,
    submitted_via           VARCHAR,
    company_response        VARCHAR,
    company_public_response VARCHAR,
    timely                  VARCHAR,
    tags                    VARCHAR,
    _loaded_at              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Transient landing table: each load window is written here first, then MERGEd into RAW_COMPLAINTS.
CREATE TRANSIENT TABLE IF NOT EXISTS RAW.RAW_COMPLAINTS_STAGE LIKE RAW.RAW_COMPLAINTS;

-- One row per successfully loaded window. Drives incremental windows and resumable backfills.
CREATE TABLE IF NOT EXISTS RAW.LOAD_AUDIT (
    run_id         VARCHAR,
    window_start   DATE,
    window_end     DATE,
    expected_rows  NUMBER,
    loaded_rows    NUMBER,
    loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
