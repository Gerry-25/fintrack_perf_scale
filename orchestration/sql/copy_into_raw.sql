-- ============================================================
-- Chargement horaire RAW (exécuté par le DAG fintrack_pipeline)
-- ============================================================
-- En production, le core banking dépose ses fichiers dans un stage EXTERNE
-- (S3) partitionné par date/heure :
--   s3://fintrack-landing/<tenant>/<YYYYMMDD>/<HH>/raw_<table>_*.csv.gz
--
--   CREATE STAGE RAW.fintrack_landing
--     URL = 's3://fintrack-landing/'
--     STORAGE_INTEGRATION = si_fintrack_landing
--     FILE_FORMAT = RAW.ff_csv_gz;
--
-- COPY INTO est idempotent : Snowflake garde 64 jours de métadonnées de
-- chargement par fichier → un retry Airflow ne recharge pas deux fois le
-- même fichier.
-- Templating Jinja Airflow : {{ data_interval_start }} = début de l'heure.
-- ============================================================

ALTER SESSION SET QUERY_TAG = '{"team":"data-eng","project":"fintrack","layer":"ingestion","dag_run":"{{ run_id }}"}';

COPY INTO FINTRACK_PROD.RAW.raw_transactions
FROM @FINTRACK_PROD.RAW.fintrack_landing
PATTERN = '.*/{{ data_interval_start.strftime("%Y%m%d/%H") }}/raw_transactions_.*[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = FINTRACK_PROD.RAW.ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'CONTINUE';

COPY INTO FINTRACK_PROD.RAW.raw_virements
FROM @FINTRACK_PROD.RAW.fintrack_landing
PATTERN = '.*/{{ data_interval_start.strftime("%Y%m%d/%H") }}/raw_virements.*[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = FINTRACK_PROD.RAW.ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'CONTINUE';

-- Référentiels : photo complète, livrée une fois par jour (heure 02)
{% if data_interval_start.hour == 2 %}
CREATE OR REPLACE TEMPORARY TABLE tmp_comptes LIKE FINTRACK_PROD.RAW.raw_comptes;
COPY INTO tmp_comptes
FROM @FINTRACK_PROD.RAW.fintrack_landing
PATTERN = '.*/{{ data_interval_start.strftime("%Y%m%d") }}/02/raw_comptes.*[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = FINTRACK_PROD.RAW.ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'ABORT_STATEMENT';
-- Remplacement atomique de la photo (le snapshot dbt historise les écarts)
INSERT OVERWRITE INTO FINTRACK_PROD.RAW.raw_comptes SELECT * FROM tmp_comptes;
{% endif %}

-- Contrôle : nombre de lignes chargées dans l'heure, rejets inclus
SELECT table_name, SUM(row_count) AS lignes_chargees, SUM(error_count) AS lignes_rejetees
FROM TABLE(FINTRACK_PROD.INFORMATION_SCHEMA.COPY_HISTORY(
    TABLE_NAME => 'RAW.RAW_TRANSACTIONS',
    START_TIME => DATEADD(HOUR, -2, CURRENT_TIMESTAMP())))
GROUP BY table_name;
