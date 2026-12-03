-- ============================================================
-- MART — Solde journalier par compte (EUR)
-- ============================================================
-- Une ligne par (compte, jour AVEC mouvement) : flux transactions validées
-- + flux virements exécutés, et solde cumulé en EUR.
--
-- Pas de densification jour par jour : 1M comptes × 730 jours = 730M lignes
-- dont >95 % sans mouvement. Pour un solde à une date D, prendre la
-- dernière ligne <= D (jointure « as-of ») :
--   select * from mart_solde_journalier
--   where jour <= :d
--   qualify row_number() over (partition by compte_id order by jour desc) = 1;
--
-- Incrémental (TODO Sprint 4 résolu) — delete+insert par jour :
--   - on recalcule les N derniers jours (var solde_recalcul_days) ;
--   - le solde de départ de chaque compte est repris de la dernière ligne
--     déjà calculée AVANT la fenêtre (pas de re-sommation de tout
--     l'historique : coût proportionnel à la fenêtre, plus au passé) ;
--   - unique_key = jour : dbt supprime tous les jours présents dans le lot
--     puis réinsère → la fenêtre est remplacée en bloc, y compris les lignes
--     d'un compte dont tous les mouvements du jour auraient été annulés.
--   Les corrections plus anciennes que la fenêtre (rares, cf. rattrapage
--   hebdo de fct_transactions) sont absorbées par le --full-refresh
--   hebdomadaire de ce modèle (DAG Airflow, branche weekly).
--
-- Corrections vs version fournie :
--   - virements convertis en EUR (ils étaient sommés en devise d'origine) ;
--   - solde_initial (devise du compte) converti en EUR ;
--   - flux transactions = montant_signe_eur recalculé au taux historique.
-- ============================================================

{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='jour',
        cluster_by=['jour', 'tenant_id'],
        on_schema_change='append_new_columns',
        tags=['marts', 'finance', 'solde', 'daily']
    )
}}

{% set recalcul_days = var('solde_recalcul_days', 7) %}

with
{% if is_incremental() %}
borne as (
    -- coalesce : table existante mais vide (ex. après un run --empty en CI)
    select coalesce(dateadd('day', -{{ recalcul_days }}, max(jour)), '1900-01-01'::date) as jour_min from {{ this }}
),
{% endif %}

tx as (
    select
        tenant_id,
        compte_id,
        jour_transaction as jour,
        sum(montant_signe_eur) as flux_tx_eur,
        count(*)               as nb_transactions
    from {{ ref('fct_transactions') }}
    where statut = 'validee'
    {% if is_incremental() %}
      and jour_transaction >= (select jour_min from borne)
    {% endif %}
    group by 1, 2, 3
),

vir as (
    select
        tenant_id,
        compte_id,
        jour_virement as jour,
        sum(montant_signe_eur) as flux_vir_eur,
        count(*)               as nb_virements
    from {{ ref('fct_virements') }}
    where true
    {% if is_incremental() %}
      and jour_virement >= (select jour_min from borne)
    {% endif %}
    group by 1, 2, 3
),

flux_jour as (
    select
        coalesce(tx.tenant_id, vir.tenant_id)  as tenant_id,
        coalesce(tx.compte_id, vir.compte_id)  as compte_id,
        coalesce(tx.jour, vir.jour)            as jour,
        coalesce(tx.flux_tx_eur, 0)            as flux_transactions,
        coalesce(vir.flux_vir_eur, 0)          as flux_virements,
        coalesce(tx.nb_transactions, 0)        as nb_transactions,
        coalesce(vir.nb_virements, 0)          as nb_virements
    from tx
    full outer join vir
        on tx.compte_id = vir.compte_id
       and tx.jour = vir.jour
),

fx_min as (
    select min(date_cotation) as premiere_cotation from {{ ref('int_fx_rates_daily') }}
),

comptes as (
    select
        c.compte_id,
        c.devise,
        c.solde_initial,
        case
            when c.devise = 'EUR' then c.solde_initial
            else round(c.solde_initial / nullif(fx.taux, 0), 2)
        end as solde_initial_eur
    from {{ ref('dim_comptes') }} c
    cross join fx_min
    left join {{ ref('int_fx_rates_daily') }} fx
        on fx.devise_cible = c.devise
       -- taux à l'ouverture, borné au début du référentiel FX
       and fx.date_cotation = greatest(c.date_ouverture, fx_min.premiere_cotation)
),

{% if is_incremental() %}
solde_avant_fenetre as (
    select compte_id, solde_cumule_eur as solde_depart
    from {{ this }}
    where jour < (select jour_min from borne)
    qualify row_number() over (partition by compte_id order by jour desc) = 1
),
{% endif %}

final as (
    select
        f.tenant_id,
        f.compte_id,
        f.jour,
        f.nb_transactions,
        f.nb_virements,
        f.flux_transactions,
        f.flux_virements,
        f.flux_transactions + f.flux_virements as flux_total_jour,
        {% if is_incremental() %}
        coalesce(sa.solde_depart, c.solde_initial_eur, 0)
        {% else %}
        coalesce(c.solde_initial_eur, 0)
        {% endif %}
        + sum(f.flux_transactions + f.flux_virements) over (
            partition by f.compte_id
            order by f.jour
            rows between unbounded preceding and current row
        ) as solde_cumule_eur
    from flux_jour f
    inner join comptes c on f.compte_id = c.compte_id
    {% if is_incremental() %}
    left join solde_avant_fenetre sa on f.compte_id = sa.compte_id
    {% endif %}
)

select * from final
