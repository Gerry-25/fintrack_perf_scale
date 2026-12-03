-- ============================================================
-- MART — Détection d'anomalies (Z-score par compte, 90 jours glissants)
-- ============================================================
-- Une transaction validée est anormale si son montant s'écarte de plus de
-- var('anomaly_zscore_threshold') (3) écarts-types de la moyenne du compte
-- sur les 90 JOURS précédents.
--
-- Choix techniques :
--   - Fenêtre temporelle (RANGE … INTERVAL '90 days'), pas un nombre de
--     lignes : « 90 lignes » couvre une semaine pour un compte pro et deux
--     ans pour un livret — ce ne serait pas une moyenne mobile 90 jours.
--   - La transaction évaluée est EXCLUE de son propre historique (sinon un
--     montant extrême gonfle l'écart-type et masque sa propre anomalie) :
--     on calcule n, Σx, Σx² sur la fenêtre puis on retire la ligne courante.
--     Écart-type échantillon : sqrt((Σx² − (Σx)²/n) / (n − 1)).
--   - Pas de score si historique < var('anomaly_min_history') transactions.
--   - Sévérité : low ≥ 3σ, medium ≥ 4σ, high ≥ 5σ ; « none » sinon.
--
-- Incrémental delete+insert par jour : on ne recalcule que les N derniers
-- jours (var anomaly_recalcul_days) en relisant 90 jours d'historique en
-- amont de la fenêtre.
-- ============================================================

{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='jour_transaction',
        cluster_by=['jour_transaction'],
        on_schema_change='append_new_columns',
        tags=['marts', 'analytics', 'anomalies', 'daily']
    )
}}

{% set seuil = var('anomaly_zscore_threshold', 3) %}
{% set min_hist = var('anomaly_min_history', 10) %}
{% set recalcul_days = var('anomaly_recalcul_days', 3) %}

with
{% if is_incremental() %}
borne as (
    -- coalesce : table existante mais vide (ex. après un run --empty en CI)
    select coalesce(dateadd('day', -{{ recalcul_days }}, max(jour_transaction)), '1900-01-01'::date) as jour_min from {{ this }}
),
{% endif %}

tx as (
    select
        transaction_id,
        tenant_id,
        compte_id,
        date_transaction,
        jour_transaction,
        montant_eur
    from {{ ref('fct_transactions') }}
    where statut = 'validee'
    {% if is_incremental() %}
      -- 90 jours d'historique en amont de la fenêtre recalculée
      and jour_transaction >= dateadd('day', -91, (select jour_min from borne))
    {% endif %}
),

fenetre as (
    select
        *,
        count(*) over (
            partition by compte_id
            order by date_transaction
            range between interval '90 days' preceding and current row
        ) as n_win,
        sum(montant_eur) over (
            partition by compte_id
            order by date_transaction
            range between interval '90 days' preceding and current row
        ) as s_win,
        sum(montant_eur * montant_eur) over (
            partition by compte_id
            order by date_transaction
            range between interval '90 days' preceding and current row
        ) as q_win
    from tx
),

stats as (
    select
        *,
        n_win - 1                                         as n_hist,
        (s_win - montant_eur)                             as s_hist,
        (q_win - montant_eur * montant_eur)               as q_hist
    from fenetre
),

scores as (
    select
        *,
        case when n_hist >= {{ min_hist }} then s_hist / n_hist end as moyenne_90j,
        case when n_hist >= {{ min_hist }}
             then sqrt(greatest((q_hist - s_hist * s_hist / n_hist) / (n_hist - 1), 0))
        end as ecart_type_90j
    from stats
)

select
    transaction_id,
    tenant_id,
    compte_id,
    date_transaction,
    jour_transaction,
    montant_eur,
    n_hist                                     as nb_transactions_historique,
    round(moyenne_90j, 2)                      as moyenne_90j,
    round(ecart_type_90j, 2)                   as ecart_type_90j,
    round((montant_eur - moyenne_90j) / nullif(ecart_type_90j, 0), 3) as z_score,
    coalesce(abs((montant_eur - moyenne_90j) / nullif(ecart_type_90j, 0)) >= {{ seuil }}, false)
                                               as is_anomalie,
    case
        when abs((montant_eur - moyenne_90j) / nullif(ecart_type_90j, 0)) >= 5 then 'high'
        when abs((montant_eur - moyenne_90j) / nullif(ecart_type_90j, 0)) >= 4 then 'medium'
        when abs((montant_eur - moyenne_90j) / nullif(ecart_type_90j, 0)) >= {{ seuil }} then 'low'
        else 'none'
    end                                        as severite

from scores
{% if is_incremental() %}
where jour_transaction >= (select jour_min from borne)
{% endif %}
