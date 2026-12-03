-- ============================================================
-- MART — KPIs quotidiens par tenant (banque partenaire)
-- ============================================================
-- Vue macro : chaque tenant voit ses volumes, revenus, alertes.
-- Consommé par le dashboard exécutif.
--
-- Corrections vs version fournie :
--   - nb_transactions_rejetees valait TOUJOURS 0 : il était calculé sur
--     fct_transactions, qui ne contient par construction que validee /
--     en_attente. Les comptages par statut viennent désormais de
--     stg_transactions (tous statuts) ; taux_validation_pct est calculé sur
--     l'ensemble des transactions soumises.
--   - count(distinct case when …) remplacés par count_if : même résultat
--     (transaction_id est unique) sans l'agrégat DISTINCT, coûteux.
--   - Incrémental delete+insert sur les N derniers jours (var
--     kpi_recalcul_days) au lieu d'un recalcul complet sur 100M lignes à
--     chaque run.
-- ============================================================

{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='jour',
        cluster_by=['jour', 'tenant_id'],
        on_schema_change='append_new_columns',
        tags=['marts', 'analytics', 'kpi']
    )
}}

{% set recalcul_days = var('kpi_recalcul_days', 7) %}

with
{% if is_incremental() %}
borne as (
    -- coalesce : table existante mais vide (ex. après un run --empty en CI)
    select coalesce(dateadd('day', -{{ recalcul_days }}, max(jour)), '1900-01-01'::date) as jour_min from {{ this }}
),
{% endif %}

montants as (
    select
        tenant_id,
        jour_transaction as jour,
        count(distinct compte_id) as nb_comptes_actifs,
        sum(case when type_operation = 'credit' and statut = 'validee' then montant_eur else 0 end) as volume_credit_eur,
        sum(case when type_operation = 'debit'  and statut = 'validee' then montant_eur else 0 end) as volume_debit_eur,
        sum(case when statut = 'validee' then frais else 0 end) as revenus_frais_eur,
        count_if(is_flagged_for_review) as nb_transactions_flagged,
        count_if(aml_flag = 'suspicious') as nb_aml_suspicious,
        avg(fraud_score) as fraud_score_moyen,
        max(fraud_score) as fraud_score_max
    from {{ ref('fct_transactions') }}
    where true
    {% if is_incremental() %}
      and jour_transaction >= (select jour_min from borne)
    {% endif %}
    group by 1, 2
),

statuts as (
    -- tous statuts confondus (fct ne garde que validee / en_attente)
    select
        tenant_id,
        date_transaction::date as jour,
        count(*)                                   as nb_transactions,
        count_if(statut = 'validee')               as nb_transactions_validees,
        count_if(statut = 'en_attente')            as nb_transactions_en_attente,
        count_if(statut = 'rejetee')               as nb_transactions_rejetees,
        count_if(statut = 'annulee')               as nb_transactions_annulees,
        count_if(statut = 'en_cours_verification') as nb_transactions_en_verification
    from {{ ref('stg_transactions') }}
    where is_reversal = false
    {% if is_incremental() %}
      and date_transaction >= (select jour_min from borne)
    {% endif %}
    group by 1, 2
),

tenants as (
    select tenant_id, tenant_code, tenant_name, contract_tier
    from {{ ref('dim_tenants') }}
)

select
    s.jour,
    s.tenant_id,
    t.tenant_code,
    t.tenant_name,
    t.contract_tier,
    s.nb_transactions,
    coalesce(m.nb_comptes_actifs, 0) as nb_comptes_actifs,
    s.nb_transactions_validees,
    s.nb_transactions_en_attente,
    s.nb_transactions_rejetees,
    s.nb_transactions_annulees,
    s.nb_transactions_en_verification,
    round(100.0 * s.nb_transactions_validees / nullif(s.nb_transactions, 0), 2) as taux_validation_pct,
    round(100.0 * s.nb_transactions_rejetees / nullif(s.nb_transactions, 0), 2) as taux_rejet_pct,
    coalesce(m.volume_credit_eur, 0) as volume_credit_eur,
    coalesce(m.volume_debit_eur, 0) as volume_debit_eur,
    coalesce(m.volume_credit_eur, 0) - coalesce(m.volume_debit_eur, 0) as volume_net_eur,
    coalesce(m.revenus_frais_eur, 0) as revenus_frais_eur,
    coalesce(m.nb_transactions_flagged, 0) as nb_transactions_flagged,
    coalesce(m.nb_aml_suspicious, 0) as nb_aml_suspicious,
    m.fraud_score_moyen,
    m.fraud_score_max

from statuts s
left join montants m on s.tenant_id = m.tenant_id and s.jour = m.jour
left join tenants t on s.tenant_id = t.tenant_id
