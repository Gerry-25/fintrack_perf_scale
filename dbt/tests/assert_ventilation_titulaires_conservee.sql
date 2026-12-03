-- La ventilation par titulaire conserve le total : Σ dépenses ventilées =
-- Σ débits validés des comptes couverts par la bridge (tolérance 0,01 %
-- pour les arrondis).
{{ config(tags=['bridge', 'daily']) }}

with ventile as (
    select mois, sum(depenses_ventilees_eur) as total_ventile
    from {{ ref('mart_depenses_titulaires_mensuel') }}
    group by mois
),

source as (
    select f.mois_transaction as mois, sum(f.montant_eur) as total_source
    from {{ ref('fct_transactions') }} f
    where f.statut = 'validee'
      and f.type_operation = 'debit'
      and exists (select 1 from {{ ref('bridge_comptes_titulaires') }} b where b.compte_id = f.compte_id)
    group by 1
)

select s.mois, s.total_source, v.total_ventile
from source s
left join ventile v on s.mois = v.mois
where abs(coalesce(v.total_ventile, 0) - s.total_source) > greatest(0.0001 * abs(s.total_source), 1)
