-- ============================================================
-- FCT TRANSACTIONS (v1) — table de faits principale
-- ============================================================
-- Volume cible : 50-100M lignes. Grain : une transaction validee ou
-- en_attente, hors reversals.
--
-- Stratégie incrémentale (US 3.1) — merge sur transaction_id :
--   1. LECTURE : delta de stg_transactions depuis le watermark _loaded_at
--      (macro incremental_watermark_filter, var incremental_lookback_days).
--   2. STATUTS : en incrémental, on ne filtre PAS sur le statut. Une
--      transaction en_attente qui devient rejetee doit atteindre le MERGE
--      pour que sa ligne soit mise à jour… puis purgée par le post-hook.
--      Le squelette filtrait `statut in ('validee','en_attente')` dans le
--      lot : la nouvelle version était écartée et la ligne restait
--      en_attente pour toujours dans le fait.
--   3. PRUNING DU MERGE : incremental_predicates limite la lecture/réécriture
--      de la cible aux partitions des N derniers jours
--      (var merge_target_window_days). Sur une table clusterisée par mois,
--      le MERGE ne touche plus que ~3 mois sur 24.
--      Corollaire : une mise à jour plus ancienne que la fenêtre ne trouverait
--      pas sa ligne et serait INSÉRÉE en doublon → on l'écarte du lot ; elle
--      est signalée par le test assert_fct_transactions_synchro_stg (warn) et
--      rattrapée par le run hebdomadaire élargi (DAG Airflow).
--
-- FX historisé (US 4.2) : montant_eur = montant / taux du jour de la
-- transaction (int_fx_rates_daily, base EUR). Le squelette MULTIPLIAIT
-- par le taux (1 EUR = 1,08 USD ⇒ 100 USD = 92,59 EUR, pas 108 EUR) et
-- montant_signe_eur reprenait la valeur du système source, incohérente
-- avec montant_eur.
--
-- Clustering : (mois, tenant_id). Mois en tête : le MERGE (prédicat sur la
-- date seule) et les dashboards exécutifs (toutes banques) filtrent sur la
-- date ; les dashboards marque blanche filtrent tenant + date et profitent
-- des deux clés. Cardinalité faible (24 × 15) → profondeur < 3 tenable.
-- ============================================================

{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        incremental_strategy='merge',
        merge_update_columns=[
            'statut', 'date_settlement',
            'montant_eur', 'montant_signe_eur', 'taux_fx_eur', 'fx_source',
            'aml_flag', 'aml_score', 'fraud_score', 'is_flagged_for_review',
            'is_reconciled', 'reconciliation_batch_id',
            'updated_at', '_loaded_at'
        ],
        incremental_predicates=[
            "DBT_INTERNAL_DEST.date_transaction >= " ~ merge_window_start()
        ],
        cluster_by=["date_trunc('month', date_transaction)", 'tenant_id'],
        on_schema_change='append_new_columns',
        alias='fct_transactions',
        tags=['marts', 'core', 'fct', 'incremental', 'critical'],
        pre_hook=[
            "{{ log_incremental_run('fct_transactions', 'pre') }}"
        ],
        post_hook=[
            "delete from {{ this }} where statut not in ('validee', 'en_attente') and date_transaction >= {{ merge_window_start() }}",
            "{{ log_incremental_run('fct_transactions', 'post', 'date_transaction') }}"
        ]
    )
}}

with base as (
    select * from {{ ref('int_transactions_normalisees') }}
    where is_reversal = false              -- immuable : filtré dans tous les modes
    {% if is_incremental() %}
        and {{ incremental_watermark_filter('_loaded_at') }}
        and date_transaction >= {{ merge_window_start() }}
    {% else %}
        and statut in ('validee', 'en_attente')
    {% endif %}
),

fx as (
    select
        date_cotation,
        devise_cible as devise,
        taux
    from {{ ref('int_fx_rates_daily') }}
),

converti as (
    select
        b.*,
        fx.taux as taux_fx_eur,
        case
            when b.devise = 'EUR'                    then 'eur'
            when fx.taux is not null                 then 'referentiel'
            when b.taux_change_applique is not null  then 'taux_source'
            else 'absent'
        end as fx_source,
        case
            when b.devise = 'EUR'                    then b.montant
            when fx.taux > 0                         then round(b.montant / fx.taux, 2)
            -- repli : taux client du système source (EUR par unité de devise)
            else round(b.montant * b.taux_change_applique, 2)
        end as montant_eur_calc
    from base b
    left join fx
        on b.jour_transaction = fx.date_cotation
       and b.devise = fx.devise
)

select
    {{ fct_transactions_columns() }}

from converti
