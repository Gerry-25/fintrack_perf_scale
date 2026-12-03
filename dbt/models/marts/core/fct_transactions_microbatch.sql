-- ============================================================
-- FCT TRANSACTIONS — PROTOTYPE MICROBATCH (US 3.2, dbt ≥ 1.9)
-- ============================================================
-- Même sortie que fct_transactions (macro fct_transactions_columns), mais
-- avec la stratégie `microbatch` :
--   - dbt découpe le travail en batches journaliers sur event_time
--     (date_transaction) et filtre AUTOMATIQUEMENT les ref() amont qui
--     déclarent un event_time (ici stg_transactions) ;
--   - chaque batch est REMPLACÉ (delete+insert sur Snowflake) : pas de clé
--     unique, pas de MERGE ligne à ligne ;
--   - lookback = 3 : chaque run retraite les 3 jours précédents ;
--   - un batch en échec se rejoue seul (`dbt retry`), backfill ciblé par
--     --event-time-start / --event-time-end.
--
-- Ce modèle est un prototype de benchmark : tag `experimental`, exclu des
-- sélecteurs de production (selectors.yml). Recommandation finale et
-- mesures : docs/PERF_LOG.md §Merge vs Microbatch.
--
-- Limite structurante pour FinTrack : microbatch raisonne sur la date
-- MÉTIER (date_transaction), pas sur la date de CHARGEMENT. Une transaction
-- dont le statut change 10 jours après sa date n'est revue que si un batch
-- couvre ce jour-là — avec lookback = 3, la mise à jour est perdue.
-- ============================================================

{{
    config(
        materialized='incremental',
        incremental_strategy='microbatch',
        event_time='date_transaction',
        batch_size='day',
        lookback=3,
        begin=var('microbatch_begin'),
        cluster_by=["date_trunc('month', date_transaction)", 'tenant_id'],
        tags=['marts', 'core', 'fct', 'experimental', 'microbatch']
    )
}}

with tx as (
    -- filtré automatiquement par dbt sur la fenêtre du batch (event_time)
    select * from {{ ref('stg_transactions') }}
    where is_reversal = false
      and statut in ('validee', 'en_attente')
),

comptes as (
    select
        compte_id,
        type_compte,
        customer_segment,
        pays as pays_compte
    from {{ ref('stg_comptes') }}
),

categories as (
    select categorie_id, nom_categorie, type_categorie, groupe
    from {{ ref('stg_categories') }}
),

base as (
    select
        tx.*,
        c.type_compte,
        c.customer_segment,
        c.pays_compte,
        cat.nom_categorie,
        cat.type_categorie,
        cat.groupe,
        date_trunc('month', tx.date_transaction)::date as mois_transaction,
        date_trunc('week',  tx.date_transaction)::date as semaine_transaction,
        date_trunc('day',   tx.date_transaction)::date as jour_transaction
    from tx
    left join comptes c on tx.compte_id = c.compte_id
    left join categories cat on tx.categorie_id = cat.categorie_id
),

fx as (
    select date_cotation, devise_cible as devise, taux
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
