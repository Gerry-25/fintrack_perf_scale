-- Toute transaction en devise étrangère doit être convertie avec le
-- référentiel historique (fx_source = 'referentiel'). Un repli sur le taux
-- du système source signale un trou dans raw_fx_rates.
{{ config(severity='warn', tags=['fx']) }}

select fx_source, devise, count(*) as nb_transactions
from {{ ref('fct_transactions') }}
where devise <> 'EUR'
  and fx_source <> 'referentiel'
group by 1, 2
