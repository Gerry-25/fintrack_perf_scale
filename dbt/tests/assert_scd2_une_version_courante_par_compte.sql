-- US 4.1 — Chaque compte présent à la source a EXACTEMENT une version
-- courante dans dim_comptes_scd2 (ni zéro, ni plusieurs).
-- (Le test `unique where is_current` du YAML ne détecte pas le cas « zéro ».)
{{ config(tags=['scd2']) }}

with courantes as (
    select compte_id, count_if(is_current) as nb_courantes
    from {{ ref('dim_comptes_scd2') }}
    group by compte_id
)

select
    s.compte_id,
    coalesce(c.nb_courantes, 0) as nb_courantes
from {{ ref('stg_comptes') }} s
left join courantes c on s.compte_id = c.compte_id
where coalesce(c.nb_courantes, 0) <> 1
