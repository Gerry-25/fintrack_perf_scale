-- ============================================================
-- SCRIPT 05 — Tables d'audit pour hooks dbt
-- ============================================================
-- Ces tables sont aussi créées automatiquement par la macro
-- ensure_audit_tables() (on-run-start) ; ce script sert au provisioning
-- initial de la prod et documente leur structure.
-- ============================================================

USE ROLE FINTRACK_TRANSFORM_ROLE;
USE DATABASE FINTRACK_PROD;
USE SCHEMA AUDIT;

-- Journal pre/post des modèles incrémentaux (macro log_incremental_run)
CREATE TABLE IF NOT EXISTS dbt_run_log (
    run_id                  VARCHAR(100),
    model_name              VARCHAR(200),
    phase                   VARCHAR(20),          -- 'pre' | 'post'
    invocation_id           VARCHAR(100),
    target_name             VARCHAR(50),
    run_started_at          TIMESTAMP_NTZ,
    logged_at               TIMESTAMP_NTZ,
    max_date_transaction_processed TIMESTAMP_NTZ,
    row_count               INTEGER
);

-- Résultat de chaque nœud dbt (macro log_run_results, on-run-end).
-- query_id ⨝ SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY → bytes, partitions, spill
-- (cf. script 04 §5) : c'est la source des tableaux avant/après de PERF_LOG.
CREATE TABLE IF NOT EXISTS dbt_run_results (
    invocation_id           VARCHAR(100),
    target_name             VARCHAR(50),
    unique_id               VARCHAR(500),
    node_name               VARCHAR(200),
    resource_type           VARCHAR(30),
    materialized            VARCHAR(30),
    is_incremental_run      BOOLEAN,
    status                  VARCHAR(30),
    execution_time_s        NUMBER(12, 3),
    rows_affected           NUMBER(38, 0),
    query_id                VARCHAR(100),
    thread_id               VARCHAR(50),
    started_at              TIMESTAMP_NTZ,
    completed_at            TIMESTAMP_NTZ,
    run_started_at          TIMESTAMP_NTZ,
    logged_at               TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS pipeline_metrics (
    metric_date             DATE,
    metric_name             VARCHAR(100),
    metric_value            NUMBER(20, 4),
    context                 VARIANT,
    logged_at               TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Cas de test CDC injectés par le script 06
CREATE TABLE IF NOT EXISTS cdc_test_cases (
    scenario        VARCHAR(50),
    transaction_id  NUMBER(18, 0),
    attendu         VARCHAR(200),
    injected_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
-- Le script 06 tourne sous FINTRACK_INGESTION_ROLE
GRANT USAGE ON SCHEMA FINTRACK_PROD.AUDIT TO ROLE FINTRACK_INGESTION_ROLE;
GRANT SELECT, INSERT ON TABLE cdc_test_cases TO ROLE FINTRACK_INGESTION_ROLE;
