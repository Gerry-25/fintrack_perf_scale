-- ============================================================
-- SCRIPT 06 — Simulation de flux CDC pour tester l'incrémental,
--             le SCD2 et l'observabilité
-- ============================================================
-- Le core banking envoie des VERSIONS successives d'une même transaction
-- (append-only) : une transaction `en_attente` réapparaît plus tard en
-- `validee` ou `rejetee` avec un nouveau _loaded_at.
--
-- Chaque scénario est tracé dans AUDIT.cdc_test_cases pour pouvoir
-- vérifier après `dbt build` que le merge a fait ce qu'il fallait
-- (requêtes de contrôle en fin de script).
--
-- Ordre d'exécution conseillé :
--   1. dbt build (full refresh initial)               → état de référence
--   2. Sections A → E de ce script
--   3. dbt build --select stg_transactions+ (incrémental)
--   4. Requêtes de contrôle (section Z)
--   5. Section F (comptes) + dbt snapshot, 3 fois     → SCD2
--   6. Section G (anomalie de volume) + dbt build     → Elementary
-- ============================================================

USE ROLE FINTRACK_INGESTION_ROLE;
USE WAREHOUSE WH_INGESTION;
USE DATABASE FINTRACK_PROD;
USE SCHEMA RAW;

ALTER SESSION SET QUERY_TAG = '{"team":"data-eng","project":"fintrack","layer":"test","step":"simulate_cdc"}';

-- Prérequis : AUDIT.cdc_test_cases existe et FINTRACK_INGESTION_ROLE a
-- SELECT / INSERT dessus (script 05, exécuté avec FINTRACK_TRANSFORM_ROLE).
-- Le rôle d'ingestion n'a pas CREATE TABLE sur AUDIT : on ne la crée pas ici.

-- Dernière version connue de chaque transaction (RAW est append-only)
CREATE OR REPLACE TEMPORARY TABLE tmp_last_version AS
SELECT *
FROM raw_transactions
QUALIFY ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY _loaded_at DESC, updated_at DESC) = 1;

-- ------------------------------------------------------------
-- A. 1 000 transactions récentes en_attente → validee
--    Attendu : fct_transactions.statut = 'validee', aucune ligne dupliquée
-- ------------------------------------------------------------
CREATE OR REPLACE TEMPORARY TABLE tmp_a AS
SELECT transaction_id FROM tmp_last_version
WHERE statut = 'en_attente' AND is_test = FALSE AND is_reversal = FALSE
  AND date_transaction >= DATEADD(day, -60, (SELECT MAX(date_transaction) FROM tmp_last_version))
ORDER BY transaction_id
LIMIT 1000;

INSERT INTO raw_transactions
SELECT * REPLACE (
    'validee'                               AS statut,
    'en_attente'                            AS statut_precedent,
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ      AS updated_at,
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ      AS _loaded_at
)
FROM tmp_last_version WHERE transaction_id IN (SELECT transaction_id FROM tmp_a);

INSERT INTO AUDIT.cdc_test_cases (scenario, transaction_id, attendu)
SELECT 'A_attente_vers_validee', transaction_id, 'statut=validee dans fct, 1 seule ligne' FROM tmp_a;

-- ------------------------------------------------------------
-- B. 300 transactions en_attente → rejetee
--    Attendu : SUPPRIMÉES de fct_transactions (grain = validee/en_attente)
--    C'est le cas que le squelette d'origine ratait : le filtre
--    `statut in ('validee','en_attente')` excluait la nouvelle version du
--    lot incrémental, la ligne restait 'en_attente' à vie dans le fait.
-- ------------------------------------------------------------
CREATE OR REPLACE TEMPORARY TABLE tmp_b AS
SELECT transaction_id FROM tmp_last_version
WHERE statut = 'en_attente' AND is_test = FALSE AND is_reversal = FALSE
  AND date_transaction >= DATEADD(day, -60, (SELECT MAX(date_transaction) FROM tmp_last_version))
  AND transaction_id NOT IN (SELECT transaction_id FROM tmp_a)
ORDER BY transaction_id DESC
LIMIT 300;

INSERT INTO raw_transactions
SELECT * REPLACE (
    'rejetee'                               AS statut,
    'en_attente'                            AS statut_precedent,
    'insufficient_funds'                    AS raison_rejet,
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ      AS updated_at,
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ      AS _loaded_at
)
FROM tmp_last_version WHERE transaction_id IN (SELECT transaction_id FROM tmp_b);

INSERT INTO AUDIT.cdc_test_cases (scenario, transaction_id, attendu)
SELECT 'B_attente_vers_rejetee', transaction_id, 'absente de fct' FROM tmp_b;

-- ------------------------------------------------------------
-- C. 500 transactions validées non rapprochées → rapprochées
--    Attendu : is_reconciled = TRUE + reconciliation_batch_id renseigné
-- ------------------------------------------------------------
CREATE OR REPLACE TEMPORARY TABLE tmp_c AS
SELECT transaction_id FROM tmp_last_version
WHERE statut = 'validee' AND is_reconciled = FALSE AND is_test = FALSE AND is_reversal = FALSE
  AND date_transaction >= DATEADD(day, -60, (SELECT MAX(date_transaction) FROM tmp_last_version))
ORDER BY transaction_id
LIMIT 500;

INSERT INTO raw_transactions
SELECT * REPLACE (
    TRUE                                    AS is_reconciled,
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ      AS date_reconciliation,
    'BATCH-CDC-TEST'                        AS reconciliation_batch_id,
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ      AS updated_at,
    CURRENT_TIMESTAMP()::TIMESTAMP_NTZ      AS _loaded_at
)
FROM tmp_last_version WHERE transaction_id IN (SELECT transaction_id FROM tmp_c);

INSERT INTO AUDIT.cdc_test_cases (scenario, transaction_id, attendu)
SELECT 'C_rapprochement', transaction_id, 'is_reconciled=true, batch=BATCH-CDC-TEST' FROM tmp_c;

-- ------------------------------------------------------------
-- D. Deux versions de la même transaction DANS LE MÊME LOT
--    Attendu : la version au updated_at le plus récent gagne, pas d'erreur
--    "Duplicate row detected during DML action" sur le MERGE
-- ------------------------------------------------------------
CREATE OR REPLACE TEMPORARY TABLE tmp_d AS
SELECT transaction_id FROM tmp_last_version
WHERE statut = 'en_cours_verification' AND is_test = FALSE AND is_reversal = FALSE
  AND date_transaction >= DATEADD(day, -60, (SELECT MAX(date_transaction) FROM tmp_last_version))
ORDER BY transaction_id
LIMIT 50;

INSERT INTO raw_transactions
SELECT * REPLACE ('en_attente' AS statut, 'en_cours_verification' AS statut_precedent,
                  DATEADD(minute, -5, CURRENT_TIMESTAMP())::TIMESTAMP_NTZ AS updated_at,
                  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS _loaded_at)
FROM tmp_last_version WHERE transaction_id IN (SELECT transaction_id FROM tmp_d)
UNION ALL
SELECT * REPLACE ('validee' AS statut, 'en_attente' AS statut_precedent,
                  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS updated_at,
                  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS _loaded_at)
FROM tmp_last_version WHERE transaction_id IN (SELECT transaction_id FROM tmp_d);

INSERT INTO AUDIT.cdc_test_cases (scenario, transaction_id, attendu)
SELECT 'D_doublon_intra_lot', transaction_id, 'statut=validee (version la plus récente)' FROM tmp_d;

-- ------------------------------------------------------------
-- E. Mise à jour TARDIVE : transaction de plus d'un an passée en validee
--    Hors de la fenêtre de pruning du MERGE (var merge_target_window_days).
--    Attendu : détectée par le test `assert_no_late_updates_outside_merge_window`
--    (severity warn) → à traiter par un run de rattrapage élargi.
-- ------------------------------------------------------------
CREATE OR REPLACE TEMPORARY TABLE tmp_e AS
SELECT transaction_id FROM tmp_last_version
WHERE statut = 'en_attente' AND is_test = FALSE AND is_reversal = FALSE
  AND date_transaction < DATEADD(day, -365, (SELECT MAX(date_transaction) FROM tmp_last_version))
ORDER BY transaction_id
LIMIT 20;

INSERT INTO raw_transactions
SELECT * REPLACE ('validee' AS statut, 'en_attente' AS statut_precedent,
                  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS updated_at,
                  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS _loaded_at)
FROM tmp_last_version WHERE transaction_id IN (SELECT transaction_id FROM tmp_e);

INSERT INTO AUDIT.cdc_test_cases (scenario, transaction_id, attendu)
SELECT 'E_maj_tardive', transaction_id, 'warning test late updates ; ok après run de rattrapage' FROM tmp_e;

-- ------------------------------------------------------------
-- F. SCD2 — 3 changements de statut de comptes (US 4.1)
--    raw_comptes est une photo complète : mise à jour en place.
--    Exécuter F1, `dbt snapshot`, F2, `dbt snapshot`, F3, `dbt snapshot`.
-- ------------------------------------------------------------
-- F1 : compte 1 actif → suspendu (suspicion de fraude)
UPDATE raw_comptes
SET statut = 'suspendu', aml_flag = 'manual_review',
    updated_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, _loaded_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
WHERE compte_id = 1;

-- F2 : compte 1 suspendu → actif (levée de doute) + compte 2 KYC renforcé
-- UPDATE raw_comptes
-- SET statut = 'actif', aml_flag = 'cleared',
--     updated_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, _loaded_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
-- WHERE compte_id = 1;
-- UPDATE raw_comptes
-- SET kyc_level = 'advanced', kyc_date_verification = CURRENT_DATE(),
--     updated_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, _loaded_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
-- WHERE compte_id = 2;

-- F3 : compte 3 clôturé
-- UPDATE raw_comptes
-- SET statut = 'cloture',
--     updated_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, _loaded_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
-- WHERE compte_id = 3;

-- ------------------------------------------------------------
-- G. Anomalie de volumétrie (US 6.3 — Elementary)
--    Rejoue ×5 les transactions du dernier jour avec de nouveaux identifiants
--    → pic de volume sur un jour, doit être levé par elementary.volume_anomalies
-- ------------------------------------------------------------
-- INSERT INTO raw_transactions
-- SELECT * REPLACE (
--     transaction_id + (g.n * 1000000000000)          AS transaction_id,
--     external_transaction_id || '-DUP' || g.n        AS external_transaction_id,
--     CURRENT_TIMESTAMP()::TIMESTAMP_NTZ              AS _loaded_at
-- )
-- FROM tmp_last_version
-- CROSS JOIN (SELECT SEQ4() + 1 AS n FROM TABLE(GENERATOR(ROWCOUNT => 4))) g
-- WHERE date_transaction::DATE = (SELECT MAX(date_transaction)::DATE FROM tmp_last_version);

-- ============================================================
-- Z. CONTRÔLES après `dbt build --select stg_transactions+`
--    À exécuter avec un rôle qui lit les marts : FINTRACK_TRANSFORM_ROLE en
--    prod, FINTRACK_DEV_ROLE en dev (le rôle d'ingestion ne les voit pas).
--    Adapter le schéma : FINTRACK_PROD.MARTS_CORE en prod,
--    FINTRACK_DEV.DEV_<USER>_MARTS_CORE en dev ; la table d'audit reste
--    FINTRACK_PROD.AUDIT.cdc_test_cases.
-- ============================================================
-- SELECT c.scenario,
--        COUNT(*)                                       AS nb_cas,
--        COUNT(f.transaction_id)                        AS presentes_dans_fct,
--        COUNT_IF(f.statut = 'validee')                 AS nb_validee,
--        COUNT_IF(f.is_reconciled)                      AS nb_rapprochees
-- FROM FINTRACK_PROD.AUDIT.cdc_test_cases c
-- LEFT JOIN FINTRACK_PROD.MARTS_CORE.fct_transactions f USING (transaction_id)
-- GROUP BY 1 ORDER BY 1;
--
-- Attendu :
--   A_attente_vers_validee  : 1000 | 1000 | 1000 | -
--   B_attente_vers_rejetee  :  300 |    0 |    0 | -
--   C_rapprochement         :  500 |  500 |  500 | 500
--   D_doublon_intra_lot     :   50 |   50 |   50 | -
--   E_maj_tardive           :   20 |   20 |    0 | -   (avant rattrapage)
--
-- Unicité (doit renvoyer 0 ligne) :
-- SELECT transaction_id, COUNT(*) FROM MARTS_CORE.fct_transactions GROUP BY 1 HAVING COUNT(*) > 1;
