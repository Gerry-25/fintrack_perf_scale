-- ============================================================
-- MART — Cohortes de rétention (M+0 … M+12)
-- ============================================================
-- Cohorte = mois d'ouverture du compte. Un compte est « actif » un mois
-- donné s'il a au moins 1 transaction validée dans ce mois.
--
--   taux_retention_pct = nb_utilisateurs_actifs / nb_utilisateurs_cohorte
--
-- Couverture des données : un couple (cohorte, offset) n'est produit que si
-- le mois observé est COUVERT par l'historique de transactions. Sinon une
-- cohorte 2019 afficherait 0 % de rétention en 2019-2022… par simple
-- absence de données (biais classique). periode_complete = false signale
-- le mois en cours (partiel).
--
-- Grille complète (cross join cohortes × offsets 0..12) : un mois sans
-- aucun actif apparaît avec 0 au lieu de disparaître.
-- ============================================================

{{
    config(
        materialized='table',
        tags=['marts', 'analytics', 'retention', 'daily']
    )
}}

with comptes as (
    select
        compte_id,
        date_trunc('month', date_ouverture)::date as cohort_mois
    from {{ ref('dim_comptes') }}
),

activite as (
    select distinct
        compte_id,
        mois_transaction
    from {{ ref('fct_transactions') }}
    where statut = 'validee'
),

couverture as (
    select
        min(mois_transaction) as premier_mois,
        max(mois_transaction) as dernier_mois,
        date_trunc('month', max(date_transaction))::date as mois_partiel,
        max(date_transaction) as derniere_tx,
        last_day(max(date_transaction)::date) as fin_dernier_mois
    from {{ ref('fct_transactions') }}
),

taille_cohortes as (
    select cohort_mois, count(*) as nb_utilisateurs_cohorte
    from comptes
    group by 1
),

offsets as (
    select row_number() over (order by seq4()) - 1 as mois_offset
    from table(generator(rowcount => 13))
),

grille as (
    select
        tc.cohort_mois,
        o.mois_offset,
        dateadd('month', o.mois_offset, tc.cohort_mois)::date as mois_observe,
        tc.nb_utilisateurs_cohorte
    from taille_cohortes tc
    cross join offsets o
    cross join couverture cv
    where dateadd('month', o.mois_offset, tc.cohort_mois) between cv.premier_mois and cv.dernier_mois
),

actifs as (
    select
        c.cohort_mois,
        datediff('month', c.cohort_mois, a.mois_transaction) as mois_offset,
        count(distinct a.compte_id) as nb_utilisateurs_actifs
    from activite a
    inner join comptes c on a.compte_id = c.compte_id
    where datediff('month', c.cohort_mois, a.mois_transaction) between 0 and 12
    group by 1, 2
)

select
    g.cohort_mois,
    g.mois_offset,
    g.mois_observe,
    g.nb_utilisateurs_cohorte,
    coalesce(a.nb_utilisateurs_actifs, 0) as nb_utilisateurs_actifs,
    round(100.0 * coalesce(a.nb_utilisateurs_actifs, 0) / nullif(g.nb_utilisateurs_cohorte, 0), 2)
        as taux_retention_pct,
    not (g.mois_observe = cv.mois_partiel and cv.derniere_tx::date < cv.fin_dernier_mois)
        as periode_complete

from grille g
cross join couverture cv
left join actifs a
    on g.cohort_mois = a.cohort_mois
   and g.mois_offset = a.mois_offset
