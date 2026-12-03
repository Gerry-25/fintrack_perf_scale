-- ============================================================
-- SCRIPT 03 — Stage interne et COPY INTO
-- ============================================================
-- Approche production : les CSV générés par le script Python sont
-- uploadés vers un stage interne Snowflake, puis chargés en bulk
-- avec COPY INTO (parallélisation native, gestion des erreurs).
--
-- Instructions :
--   1. Générer les données :
--        python scripts/python/generate_data.py --scale M --output data/raw/
--   2. Exécuter la partie FILE FORMAT + STAGE ci-dessous
--   3. Uploader les fichiers via SnowSQL (PARALLEL = threads d'upload) :
--        PUT file://data/raw/*.csv.gz @fintrack_stage AUTO_COMPRESS=FALSE PARALLEL=16;
--   4. Exécuter les COPY INTO
--   5. Reporter durées / erreurs dans docs/PERF_LOG.md (requête en fin de script)
--
-- ⚠ CORRECTION MAJEURE vs script fourni
--   Les CSV ne contiennent pas la colonne technique _loaded_at. Avec un COPY
--   positionnel et ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE, Snowflake remplit
--   les colonnes manquantes avec NULL — PAS avec le DEFAULT de la colonne.
--   Résultat : _loaded_at NULL partout, max(_loaded_at) NULL, et TOUS les
--   modèles incrémentaux filtrant sur _loaded_at ne traitent plus rien
--   (ou retraitent tout, selon la formulation).
--   → On charge par NOM de colonne (PARSE_HEADER + MATCH_BY_COLUMN_NAME) et
--     on renseigne explicitement _loaded_at via INCLUDE_METADATA.
--     Bonus : le chargement devient robuste à l'ordre des colonnes du CSV.
-- ============================================================

USE ROLE FINTRACK_INGESTION_ROLE;
USE WAREHOUSE WH_INGESTION;
USE DATABASE FINTRACK_PROD;
USE SCHEMA RAW;

ALTER SESSION SET QUERY_TAG = '{"team":"data-eng","project":"fintrack","layer":"ingestion","step":"copy_into"}';

-- ============================================
-- FILE FORMAT réutilisable
-- ============================================
-- PARSE_HEADER = TRUE (exclusif avec SKIP_HEADER) : l'en-tête sert au
-- mapping par nom de colonne.
CREATE OR REPLACE FILE FORMAT ff_csv_gz
    TYPE = CSV
    COMPRESSION = GZIP
    FIELD_DELIMITER = ','
    RECORD_DELIMITER = '\n'
    PARSE_HEADER = TRUE
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    NULL_IF = ('', 'NULL', 'null')
    EMPTY_FIELD_AS_NULL = TRUE
    ENCODING = 'UTF-8'
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
    TRIM_SPACE = TRUE;

-- ============================================
-- STAGE INTERNE
-- ============================================
CREATE STAGE IF NOT EXISTS fintrack_stage
    FILE_FORMAT = ff_csv_gz
    COMMENT = 'Stage interne pour les CSV générés par le script Python';

-- ============================================
-- COPY INTO — commandes à exécuter APRÈS le PUT
-- ============================================
-- Options communes :
--   MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE  → mapping par nom
--   INCLUDE_METADATA (_loaded_at = METADATA$START_SCAN_TIME)
--       → horodatage de chargement, identique pour tout un COPY : c'est le
--         « watermark » utilisé par les modèles incrémentaux
--   ON_ERROR = CONTINUE sur les tables volumineuses (exigence US 1.2) ;
--   ABORT_STATEMENT sur les petits référentiels (une erreur = un bug).

-- Tenants (référentiel)
COPY INTO raw_tenants
FROM @fintrack_stage
PATTERN = '.*raw_tenants[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'ABORT_STATEMENT';

-- Catégories (référentiel hiérarchique)
COPY INTO raw_categories
FROM @fintrack_stage
PATTERN = '.*raw_categories[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'ABORT_STATEMENT';

-- FX rates
COPY INTO raw_fx_rates
FROM @fintrack_stage
PATTERN = '.*raw_fx_rates[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'ABORT_STATEMENT';

-- Comptes
COPY INTO raw_comptes
FROM @fintrack_stage
PATTERN = '.*raw_comptes[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'CONTINUE';

-- Titulaires + liens compte ↔ titulaire (Sprint 2, US 2.2)
COPY INTO raw_titulaires
FROM @fintrack_stage
PATTERN = '.*raw_titulaires[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'CONTINUE';

COPY INTO raw_compte_titulaires
FROM @fintrack_stage
PATTERN = '.*raw_compte_titulaires[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'CONTINUE';

-- Transactions — gros volume, N fichiers raw_transactions_NNNN.csv.gz
-- chargés en parallèle (1 thread par fichier). ON_ERROR CONTINUE pour
-- tolérance ; les lignes rejetées sont analysées plus bas.
COPY INTO raw_transactions
FROM @fintrack_stage
PATTERN = '.*raw_transactions_[0-9]+[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'CONTINUE';

-- Virements
COPY INTO raw_virements
FROM @fintrack_stage
PATTERN = '.*raw_virements[.]csv[.]gz'
FILE_FORMAT = (FORMAT_NAME = ff_csv_gz)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
INCLUDE_METADATA = (_loaded_at = METADATA$START_SCAN_TIME)
ON_ERROR = 'CONTINUE';

-- ============================================
-- VALIDATION POST-LOAD
-- ============================================
SELECT 'raw_tenants'             AS table_name, COUNT(*) AS row_count, COUNT_IF(_loaded_at IS NULL) AS loaded_at_null FROM raw_tenants
UNION ALL SELECT 'raw_categories',        COUNT(*), COUNT_IF(_loaded_at IS NULL) FROM raw_categories
UNION ALL SELECT 'raw_fx_rates',          COUNT(*), COUNT_IF(_loaded_at IS NULL) FROM raw_fx_rates
UNION ALL SELECT 'raw_comptes',           COUNT(*), COUNT_IF(_loaded_at IS NULL) FROM raw_comptes
UNION ALL SELECT 'raw_titulaires',        COUNT(*), COUNT_IF(_loaded_at IS NULL) FROM raw_titulaires
UNION ALL SELECT 'raw_compte_titulaires', COUNT(*), COUNT_IF(_loaded_at IS NULL) FROM raw_compte_titulaires
UNION ALL SELECT 'raw_transactions',      COUNT(*), COUNT_IF(_loaded_at IS NULL) FROM raw_transactions
UNION ALL SELECT 'raw_virements',         COUNT(*), COUNT_IF(_loaded_at IS NULL) FROM raw_virements
ORDER BY table_name;
-- Attendu : loaded_at_null = 0 partout.

-- ============================================
-- MONITORING : erreurs de chargement par fichier
-- ============================================
SELECT table_name, file_name, status, row_count, row_parsed, error_count,
       first_error_message, first_error_line_number, last_load_time
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
    TABLE_NAME => 'RAW.RAW_TRANSACTIONS',
    START_TIME => DATEADD(HOUR, -6, CURRENT_TIMESTAMP())
))
ORDER BY last_load_time DESC;

-- Détail des lignes rejetées du dernier COPY sur la session :
-- SELECT * FROM TABLE(VALIDATE(raw_transactions, JOB_ID => '_last'));

-- ============================================
-- MESURES POUR docs/PERF_LOG.md (durée, volume, erreurs par COPY)
-- ============================================
SELECT
    REGEXP_SUBSTR(query_text, 'COPY INTO (\\w+)', 1, 1, 'ie', 1) AS table_cible,
    warehouse_size,
    ROUND(total_elapsed_time / 1000, 1)                         AS elapsed_s,
    ROUND(execution_time / 1000, 1)                             AS execution_s,
    rows_produced,
    ROUND(bytes_scanned / POWER(1024, 3), 2)                    AS gb_scanned,
    start_time
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION(RESULT_LIMIT => 100))
WHERE query_type = 'COPY'
ORDER BY start_time;
