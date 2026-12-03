-- ============================================================
-- SCRIPT 04 — Analyse et features de performance (Sprint 3, US 3.3)
-- ============================================================
-- Sections :
--   1. Clustering de fct_transactions (objectif : profondeur moyenne < 3)
--   2. Search Optimization : estimation coût / bénéfice, puis activation ciblée
--   3. Capture des Query Profiles (GET_QUERY_OPERATOR_STATS) des 3 requêtes BI
--      les plus fréquentes
--   4. Coûts par modèle dbt (query tags JSON + QUERY_ATTRIBUTION_HISTORY)
--   5. Mesures avant / après des runs dbt (AUDIT.dbt_run_results ⨝ QUERY_HISTORY)
--   6. Réglages warehouses
--
-- ATTENTION : Search Optimization, Automatic Clustering et Materialized Views
-- consomment des crédits EN CONTINU (serverless). Mesurer avant d'activer.
-- ============================================================

USE ROLE FINTRACK_TRANSFORM_ROLE;
USE WAREHOUSE WH_ADHOC;
USE DATABASE FINTRACK_PROD;

-- ============================================
-- 1. CLUSTERING — fct_transactions
-- ============================================
-- Clé posée par dbt : (DATE_TRUNC('MONTH', date_transaction), tenant_id)
SELECT SYSTEM$CLUSTERING_INFORMATION('MARTS_CORE.FCT_TRANSACTIONS');
--   → lire average_depth (cible < 3), average_overlaps, partition_depth_histogram

-- Profondeur selon d'autres clés candidates (sans les appliquer) :
SELECT SYSTEM$CLUSTERING_INFORMATION('MARTS_CORE.FCT_TRANSACTIONS',
       '(tenant_id, DATE_TRUNC(''MONTH'', date_transaction))');     -- clé du squelette
SELECT SYSTEM$CLUSTERING_INFORMATION('MARTS_CORE.FCT_TRANSACTIONS',
       '(DATE_TRUNC(''DAY'', date_transaction))');                 -- trop fine ?

-- Coût de l'Automatic Clustering (crédits serverless) sur 30 jours
SELECT table_name, SUM(credits_used) AS credits_reclustering, SUM(num_rows_reclustered) AS lignes
FROM SNOWFLAKE.ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY
WHERE start_time > DATEADD(day, -30, CURRENT_TIMESTAMP())
  AND database_name = 'FINTRACK_PROD'
GROUP BY 1 ORDER BY 2 DESC;
-- Attendu après la décision « pas de clustering sur RAW » : plus aucune ligne RAW_*.

-- Si le reclustering coûte plus qu'il ne rapporte (ex. pendant un backfill) :
-- ALTER TABLE MARTS_CORE.fct_transactions SUSPEND RECLUSTER;
-- ALTER TABLE MARTS_CORE.fct_transactions RESUME RECLUSTER;

-- ============================================
-- 2. SEARCH OPTIMIZATION — évaluation puis activation ciblée
-- ============================================
-- Cas d'usage : support client / conformité qui cherche UNE transaction par
-- external_transaction_id, ou les comptes d'un IBAN. Ces colonnes à forte
-- cardinalité ne profitent pas du clustering : sans SO → full scan.

-- 2a. Estimation du coût (stockage de l'index + maintenance) AVANT activation
SELECT SYSTEM$ESTIMATE_SEARCH_OPTIMIZATION_COSTS(
    'MARTS_CORE.FCT_TRANSACTIONS', 'EQUALITY(external_transaction_id)');
SELECT SYSTEM$ESTIMATE_SEARCH_OPTIMIZATION_COSTS(
    'MARTS_CORE.DIM_COMPTES', 'EQUALITY(iban)');

-- 2b. Mesure de référence (sans SO) — noter elapsed / partitions scannées
ALTER SESSION SET USE_CACHED_RESULT = FALSE;
SELECT * FROM MARTS_CORE.fct_transactions
WHERE external_transaction_id = (SELECT MAX(external_transaction_id) FROM MARTS_CORE.fct_transactions SAMPLE (1000 ROWS));
SELECT * FROM MARTS_CORE.dim_comptes
WHERE iban = (SELECT MAX(iban) FROM MARTS_CORE.dim_comptes SAMPLE (100 ROWS));

-- 2c. Décision (cf. docs/PERF_LOG.md §Décisions) :
--   - fct_transactions.external_transaction_id : OUI — lookups unitaires
--     fréquents (support, rapprochement), table 100M, gain attendu
--     full scan → quelques partitions.
--   - dim_comptes.iban : NON — ~1M lignes / quelques dizaines de partitions :
--     le scan coûte déjà < 1 s sur XS ; l'index serait payé en continu
--     pour un gain négligeable.
--   - compte_id sur fct : NON — couvert par les requêtes (tenant, mois) et
--     par le pruning ; SO sur une colonne de jointure à cardinalité moyenne
--     rapporte peu.
-- ALTER TABLE MARTS_CORE.fct_transactions ADD SEARCH OPTIMIZATION ON EQUALITY(external_transaction_id);
--
-- ⚠ fct_transactions est reconstruite par dbt lors d'un --full-refresh :
--   la SO doit être réappliquée → post_hook conditionnel recommandé :
--   "{% if flags.FULL_REFRESH %}alter table {{ this }} add search optimization on equality(external_transaction_id){% endif %}"

-- 2d. Suivi : coût réel de la SO
SELECT table_name, SUM(credits_used) AS credits_so
FROM SNOWFLAKE.ACCOUNT_USAGE.SEARCH_OPTIMIZATION_HISTORY
WHERE start_time > DATEADD(day, -30, CURRENT_TIMESTAMP())
GROUP BY 1;

-- ============================================
-- 3. QUERY PROFILES — 3 requêtes BI les plus fréquentes
-- ============================================
-- 3a. Identifier les requêtes récurrentes (regroupées par forme paramétrée)
SELECT
    query_parameterized_hash,
    ANY_VALUE(LEFT(query_text, 300))             AS exemple,
    COUNT(*)                                     AS executions,
    ROUND(AVG(total_elapsed_time) / 1000, 2)     AS avg_elapsed_s,
    ROUND(AVG(bytes_scanned) / POWER(1024, 3), 3) AS avg_gb_scanned,
    ROUND(AVG(partitions_scanned / NULLIF(partitions_total, 0)) * 100, 1) AS pct_partitions_scannees,
    SUM(bytes_spilled_to_local_storage + bytes_spilled_to_remote_storage) AS bytes_spilled,
    ANY_VALUE(query_id)                          AS query_id_exemple
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE warehouse_name = 'WH_REPORTING'
  AND start_time > DATEADD(day, -7, CURRENT_TIMESTAMP())
  AND execution_status = 'SUCCESS'
GROUP BY 1
ORDER BY executions * avg_elapsed_s DESC
LIMIT 10;

-- 3b. Profil détaillé d'une requête (équivalent tabulaire de l'onglet
--     Profile de Snowsight, exportable dans PERF_LOG)
-- SELECT operator_id, operator_type,
--        operator_statistics:pruning:partitions_scanned::int AS partitions_scanned,
--        operator_statistics:pruning:partitions_total::int   AS partitions_total,
--        operator_statistics:spilling:bytes_spilled_local_storage::int AS spill_local,
--        execution_time_breakdown:overall_percentage::float  AS pct_temps
-- FROM TABLE(GET_QUERY_OPERATOR_STATS('<query_id>'))
-- ORDER BY pct_temps DESC;

-- 3c. Les 3 requêtes de référence rejouées avant / après optimisation
--     (résultats et analyse : docs/PERF_LOG.md §Analyse Query Profile)
-- Q1 — Dashboard marque blanche : volume mensuel d'un tenant
SELECT mois_transaction, type_operation, COUNT(*), SUM(montant_eur)
FROM MARTS_CORE.fct_transactions
WHERE tenant_id = 3
  AND date_transaction >= DATEADD(month, -3, (SELECT MAX(date_transaction) FROM MARTS_CORE.fct_transactions))
GROUP BY 1, 2;

-- Q2 — Dashboard exécutif : KPIs 30 jours toutes banques
SELECT jour, SUM(nb_transactions), SUM(volume_debit_eur), AVG(taux_validation_pct)
FROM MARTS_ANALYTICS.mart_tenant_kpis_daily
WHERE jour >= DATEADD(day, -30, (SELECT MAX(jour) FROM MARTS_ANALYTICS.mart_tenant_kpis_daily))
GROUP BY 1 ORDER BY 1;

-- Q3 — Finance : transactions non rapprochées > 3 jours par tenant
SELECT tenant_id, COUNT(*), SUM(montant_eur)
FROM MARTS_CORE.fct_transactions
WHERE is_reconciled = FALSE
  AND statut = 'validee'
  AND date_transaction < DATEADD(day, -3, CURRENT_TIMESTAMP())
  AND date_transaction >= DATEADD(day, -90, CURRENT_TIMESTAMP())
GROUP BY 1;

-- ============================================
-- 4. COÛTS PAR MODÈLE dbt (query tags JSON posés par macros/query_tags.sql)
-- ============================================
-- QUERY_ATTRIBUTION_HISTORY donne les crédits de COMPUTE réellement attribués
-- à chaque requête (et pas credits_used_cloud_services, qui ne mesure que la
-- couche services et sous-estime massivement le coût d'un modèle).
SELECT
    TRY_PARSE_JSON(q.query_tag):target::STRING  AS target,
    TRY_PARSE_JSON(q.query_tag):model::STRING   AS model,
    COUNT(*)                                     AS nb_requetes,
    ROUND(SUM(a.credits_attributed_compute), 3)  AS credits,
    ROUND(SUM(q.total_elapsed_time) / 1000 / 60, 1) AS minutes
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY a
JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q USING (query_id)
WHERE q.start_time > DATEADD(day, -7, CURRENT_TIMESTAMP())
  AND TRY_PARSE_JSON(q.query_tag):project::STRING = 'fintrack'
GROUP BY 1, 2
ORDER BY credits DESC;

-- Crédits par warehouse et par semaine (tableau « Coûts Snowflake » de PERF_LOG)
SELECT DATE_TRUNC('week', start_time) AS semaine, warehouse_name,
       ROUND(SUM(credits_used), 2) AS credits
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE warehouse_name LIKE 'WH_%'
  AND start_time > DATEADD(week, -8, CURRENT_TIMESTAMP())
GROUP BY 1, 2 ORDER BY 1, 2;

-- ============================================
-- 5. MESURES AVANT / APRÈS d'un run dbt
-- ============================================
-- AUDIT.dbt_run_results est alimenté par la macro log_run_results (on-run-end)
-- avec le query_id du statement principal de chaque modèle.
SELECT
    r.invocation_id,
    r.node_name,
    r.materialized,
    r.is_incremental_run,
    r.execution_time_s,
    r.rows_affected,
    q.warehouse_size,
    ROUND(q.bytes_scanned / POWER(1024, 3), 2)                    AS gb_scanned,
    q.partitions_scanned,
    q.partitions_total,
    ROUND(100 * q.partitions_scanned / NULLIF(q.partitions_total, 0), 1) AS pct_scanned,
    q.bytes_spilled_to_local_storage,
    q.bytes_spilled_to_remote_storage
FROM AUDIT.dbt_run_results r
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q ON q.query_id = r.query_id
WHERE r.run_started_at > DATEADD(day, -1, CURRENT_TIMESTAMP())
ORDER BY r.run_started_at DESC, r.execution_time_s DESC;

-- Durée totale par invocation (ligne « Full run » de PERF_LOG)
SELECT invocation_id, MIN(started_at) AS debut, MAX(completed_at) AS fin,
       DATEDIFF(second, MIN(started_at), MAX(completed_at)) AS duree_s,
       COUNT(*) AS nb_noeuds
FROM AUDIT.dbt_run_results
GROUP BY 1 ORDER BY debut DESC LIMIT 20;

-- ============================================
-- 6. WAREHOUSES — réglages issus de l'analyse
-- ============================================
-- Spill disque observé sur fct_transactions (full refresh) → taille au-dessus
-- UNIQUEMENT pour ce job, pas en permanence : dbt-snowflake permet un
-- warehouse par modèle (config snowflake_warehouse).
--   {{ config(snowflake_warehouse='WH_TRANSFORM_L') }}  -- si spill confirmé
--
-- WH_REPORTING : file d'attente aux heures de pointe → multi-cluster ECONOMY
-- (déjà en place) ; Query Acceleration pour absorber les scans ad hoc :
-- ALTER WAREHOUSE WH_REPORTING SET
--     ENABLE_QUERY_ACCELERATION = TRUE
--     QUERY_ACCELERATION_MAX_SCALE_FACTOR = 4;
--
-- Runs horaires courts : AUTO_SUSPEND = 60 s sur WH_TRANSFORM (facturation à
-- la seconde après la 1re minute) — un AUTO_SUSPEND de 600 s coûterait
-- jusqu'à 10 min de MEDIUM inactif par heure, soit ~30 % de la facture.
