-- US 4.2 — Recalcul indépendant de montant_eur sur un échantillon de 100
-- transactions en devise étrangère, au taux historique du jour, et contrôle
-- d'un écart < 0,01 %.
--
-- Tolérance : max(0,01 % du montant, 0,005 EUR). Le second terme absorbe
-- l'arrondi au centime (round(…, 2)) : sur 12,34 EUR, un demi-centime vaut
-- déjà 0,04 % — un seuil purement relatif échouerait sur les petits montants
-- pour une raison qui n'a rien à voir avec le FX.
--
-- Le taux est relu dans stg_fx_rates (dernière cotation <= jour) et NON dans
-- int_fx_rates_daily : on valide aussi le forward-fill au passage.
{{ config(tags=['fx', 'daily']) }}

with echantillon as (
    select transaction_id, jour_transaction, devise, montant, montant_eur
    from {{ ref('fct_transactions') }}
    where devise <> 'EUR'
      and mois_transaction = (select max(mois_transaction) from {{ ref('fct_transactions') }})
    order by hash(transaction_id)
    limit 100
),

taux_du_jour as (
    select
        e.transaction_id,
        fx.taux
    from echantillon e
    inner join {{ ref('stg_fx_rates') }} fx
        on fx.devise_cible = e.devise
       and fx.date_cotation <= e.jour_transaction
    qualify row_number() over (partition by e.transaction_id order by fx.date_cotation desc) = 1
),

controle as (
    select
        e.*,
        t.taux,
        e.montant / t.taux                                as montant_eur_attendu,
        abs(e.montant_eur - e.montant / t.taux)           as ecart_abs
    from echantillon e
    left join taux_du_jour t using (transaction_id)
)

select *
from controle
where taux is null                                         -- aucun taux trouvé
   or ecart_abs > greatest(0.0001 * abs(montant_eur_attendu), 0.005)
