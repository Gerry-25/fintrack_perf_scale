-- ============================================================
-- MART — Dépenses mensuelles ventilées par personne physique (US 2.2)
-- ============================================================
-- Utilise la bridge historisée : chaque débit d'un compte joint est réparti
-- entre les titulaires présents le jour de la transaction, au prorata de
-- leur allocation_factor. Σ ventilé = Σ des débits (aucune perte, aucun
-- double comptage) — test assert_ventilation_titulaires_conservee.
-- ============================================================

{{
    config(
        materialized='table',
        cluster_by=['mois'],
        tags=['marts', 'analytics', 'bridge', 'daily']
    )
}}

with debits as (
    select
        compte_id,
        tenant_id,
        jour_transaction,
        mois_transaction,
        groupe,
        montant_eur
    from {{ ref('fct_transactions') }}
    where statut = 'validee'
      and type_operation = 'debit'
),

bridge as (
    select compte_id, titulaire_id, allocation_factor, date_debut, date_fin
    from {{ ref('bridge_comptes_titulaires') }}
    where allocation_factor > 0
)

select
    d.mois_transaction                         as mois,
    d.tenant_id,
    b.titulaire_id,
    d.groupe                                   as groupe_categorie,
    count(*)                                   as nb_debits,
    round(sum(d.montant_eur * b.allocation_factor), 2) as depenses_ventilees_eur

from debits d
inner join bridge b
    on d.compte_id = b.compte_id
   and d.jour_transaction >= b.date_debut
   and (b.date_fin is null or d.jour_transaction < b.date_fin)
group by 1, 2, 3, 4
