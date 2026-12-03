-- Dans la période couverte par le référentiel, un taux forward-fillé ne
-- doit pas avoir plus de 5 jours (week-end prolongé + férié). Au-delà, il
-- manque des cotations dans raw_fx_rates et montant_eur est calculé sur un
-- taux périmé.
{{ config(severity='warn', tags=['fx']) }}

select devise_cible, date_cotation, date_cotation_source, jours_depuis_cotation
from {{ ref('int_fx_rates_daily') }}
where jours_depuis_cotation > 5
  and date_cotation <= (select max(date_cotation) from {{ ref('stg_fx_rates') }})
