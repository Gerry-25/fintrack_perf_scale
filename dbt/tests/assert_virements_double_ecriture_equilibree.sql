-- Invariant de la double écriture : pour chaque virement, exactement une
-- leg sortante + une leg entrante, et Σ montant_signe = 0.
{{ config(tags=['core']) }}

select
    virement_id,
    count(*)                         as nb_legs,
    count_if(virement_leg = 'sortant') as nb_sortant,
    count_if(virement_leg = 'entrant') as nb_entrant,
    sum(montant_signe)               as solde
from {{ ref('fct_virements') }}
group by virement_id
having count(*) <> 2
    or count_if(virement_leg = 'sortant') <> 1
    or sum(montant_signe) <> 0
