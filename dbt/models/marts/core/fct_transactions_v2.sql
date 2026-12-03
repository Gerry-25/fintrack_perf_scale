-- ============================================================
-- FCT TRANSACTIONS v2 — version contractuelle candidate (US 6.2)
-- ============================================================
-- Différences avec la v1 (cf. docs/CONTRACTS.md) :
--   + montant_hors_taxes_eur : montant EUR hors TVA, pour les DÉBITS
--     marchands, au taux standard du pays du marchand (seed ref_taux_tva).
--     Crédits, opérations sans marchand ou pays hors référentiel : HT = TTC.
--   + taux_tva_applique
--   ~ `groupe` renommé `groupe_categorie` (changement CASSANT : c'est ce qui
--     justifie une nouvelle version plutôt qu'un simple ajout de colonne,
--     non cassant, qui aurait pu aller dans la v1).
--
-- Matérialisation : VUE sur la v1. Pendant la période de coexistence, la v2
-- ne duplique ni le stockage (100M lignes) ni le coût du MERGE. Le jour où
-- la v2 devient la latest_version, on inverse : la logique passe dans la
-- table incrémentale et la v1 devient une vue de compatibilité, puis est
-- supprimée à sa deprecation_date.
-- ============================================================

{{
    config(
        materialized='view',
        tags=['marts', 'core', 'fct', 'contract_v2']
    )
}}

with v1 as (
    select * from {{ ref('fct_transactions', v=1) }}
),

tva as (
    select pays_code, taux_tva_standard
    from {{ ref('ref_taux_tva') }}
)

select
    v1.* exclude (groupe),
    v1.groupe                                                   as groupe_categorie,
    (case
        when v1.type_operation = 'debit' and v1.marchand_pays is not null
            then coalesce(tva.taux_tva_standard, 0)
        else 0
    end)::number(5, 3)                                          as taux_tva_applique,
    round(
        v1.montant_eur / (1 + case
            when v1.type_operation = 'debit' and v1.marchand_pays is not null
                then coalesce(tva.taux_tva_standard, 0)
            else 0
        end), 2
    )::number(15, 2)                                            as montant_hors_taxes_eur

from v1
left join tva on v1.marchand_pays = tva.pays_code
