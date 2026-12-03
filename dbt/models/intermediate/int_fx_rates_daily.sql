-- ============================================================
-- INT — Taux FX quotidiens densifiés (forward-fill des week-ends)
-- ============================================================
-- Les marchés FX ne cotent pas le week-end ni les jours fériés : on utilise
-- le dernier taux disponible (last observation carried forward).
--
-- Convention : base EUR, `taux` = nombre d'unités de devise pour 1 EUR
-- (USD 1.08 ⇒ 1 EUR = 1,08 USD). Conversion vers EUR : montant / taux.
--
-- Évolution vs version fournie : la grille de dates n'est plus codée en
-- dur (2023-01-01 → 2025-01-01) mais dérivée des données, jusqu'à
-- current_date() : une transaction du jour trouve toujours un taux, et le
-- modèle ne « casse » pas silencieusement au 1er janvier 2025.
-- date_cotation_source / jours_depuis_cotation exposent l'âge réel du taux.
-- ============================================================

{{
    config(
        materialized='table',
        tags=['intermediate', 'fx']
    )
}}

with source as (
    select date_cotation, devise_cible, taux
    from {{ ref('stg_fx_rates') }}
    where devise_source = 'EUR'
),

bornes as (
    select
        min(date_cotation) as date_min,
        greatest(max(date_cotation), current_date()) as date_max
    from source
),

date_spine as (
    select dateadd('day', g.n, b.date_min)::date as date_cotation
    from bornes b
    cross join (
        -- row_number plutôt que seq4() seul : seq4 peut présenter des trous
        select row_number() over (order by seq4()) - 1 as n
        from table(generator(rowcount => 20000))   -- ≈ 55 ans de marge
    ) g
    where dateadd('day', g.n, b.date_min) <= b.date_max
),

devises as (
    select distinct devise_cible from source
),

grille_complete as (
    select ds.date_cotation, d.devise_cible
    from date_spine ds
    cross join devises d
),

joint as (
    select
        gc.date_cotation,
        gc.devise_cible,
        last_value(s.taux ignore nulls) over (
            partition by gc.devise_cible
            order by gc.date_cotation
            rows between unbounded preceding and current row
        ) as taux_ffill,
        last_value(s.date_cotation ignore nulls) over (
            partition by gc.devise_cible
            order by gc.date_cotation
            rows between unbounded preceding and current row
        ) as date_cotation_source
    from grille_complete gc
    left join source s
        on gc.date_cotation = s.date_cotation
       and gc.devise_cible = s.devise_cible
)

select
    date_cotation,
    'EUR' as devise_source,
    devise_cible,
    taux_ffill as taux,
    date_cotation_source,
    datediff('day', date_cotation_source, date_cotation) as jours_depuis_cotation
from joint
where taux_ffill is not null

union all

-- Taux 1:1 pour EUR → EUR
select
    date_cotation,
    'EUR' as devise_source,
    'EUR' as devise_cible,
    1.0 as taux,
    date_cotation as date_cotation_source,
    0 as jours_depuis_cotation
from date_spine
