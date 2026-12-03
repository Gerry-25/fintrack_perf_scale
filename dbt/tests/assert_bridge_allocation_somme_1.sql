-- Sur chaque segment de composition d'un compte, les allocation_factor
-- des titulaires somment à 1 (tolérance d'arrondi 1e-4).
{{ config(tags=['bridge']) }}

select
    compte_id,
    date_debut,
    sum(allocation_factor) as somme_allocation
from {{ ref('bridge_comptes_titulaires') }}
group by compte_id, date_debut
having abs(sum(allocation_factor) - 1) > 0.0001
