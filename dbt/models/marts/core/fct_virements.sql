-- ============================================================
-- FCT VIREMENTS — double-écriture : 2 lignes par virement
-- ============================================================
-- Chaque virement exécuté produit :
--   - une leg "sortant" sur compte_source_id (montant négatif, porte les frais)
--   - une leg "entrant" sur compte_dest_id  (montant positif)
-- Invariant comptable : sum(montant_signe) par virement = 0
-- (test assert_virements_double_ecriture_equilibree).
--
-- Grain : (virement_id, virement_leg).
--
-- Corrections vs squelette :
--   - le `and statut = 'execute'` suivait un `where` CONDITIONNEL → SQL
--     invalide au premier build (pas de WHERE hors mode incrémental) ;
--   - un virement exécuté puis annulé restait à vie dans le fait : en mode
--     incrémental on laisse passer tous les statuts, puis le post-hook
--     purge ce qui n'est plus 'execute' (même pattern que fct_transactions).
-- ============================================================

{{
    config(
        materialized='incremental',
        unique_key=['virement_id', 'virement_leg'],
        incremental_strategy='merge',
        merge_update_columns=['statut', 'date_execution', 'frais', 'montant_eur',
                              'montant_signe_eur', 'updated_at', '_loaded_at'],
        on_schema_change='append_new_columns',
        cluster_by=["date_trunc('month', date_virement)", 'tenant_id'],
        tags=['marts', 'core', 'fct', 'incremental'],
        post_hook=[
            "delete from {{ this }} where statut <> 'execute'"
        ]
    )
}}

with virements as (
    select * from {{ ref('stg_virements') }}
    {% if is_incremental() %}
        where {{ incremental_watermark_filter('_loaded_at') }}
    {% else %}
        where statut = 'execute'
    {% endif %}
),

fx as (
    select date_cotation, devise_cible as devise, taux
    from {{ ref('int_fx_rates_daily') }}
),

virements_eur as (
    select
        v.*,
        v.date_virement::date as jour_virement,
        case
            when v.devise = 'EUR' then v.montant
            else round(v.montant / nullif(fx.taux, 0), 2)
        end as montant_eur_calc
    from virements v
    left join fx
        on v.date_virement::date = fx.date_cotation
       and v.devise = fx.devise
),

legs as (
    -- Leg débitrice : le compte source
    select
        virement_id,
        'sortant'               as virement_leg,
        tenant_id,
        compte_source_id        as compte_id,
        compte_dest_id          as contrepartie_compte_id,
        montant,
        devise,
        -montant                as montant_signe,
        montant_eur_calc        as montant_eur,
        -montant_eur_calc       as montant_signe_eur,
        frais,                  -- les frais sont supportés par l'émetteur
        date_virement,
        jour_virement,
        date_execution,
        type_virement,
        motif,
        reference,
        statut,
        updated_at,
        _loaded_at
    from virements_eur

    union all

    -- Leg créditrice : le compte destinataire
    select
        virement_id,
        'entrant'               as virement_leg,
        tenant_id,
        compte_dest_id          as compte_id,
        compte_source_id        as contrepartie_compte_id,
        montant,
        devise,
        montant                 as montant_signe,
        montant_eur_calc        as montant_eur,
        montant_eur_calc        as montant_signe_eur,
        0                       as frais,
        date_virement,
        jour_virement,
        date_execution,
        type_virement,
        motif,
        reference,
        statut,
        updated_at,
        _loaded_at
    from virements_eur
)

select
    {{ dbt_utils.generate_surrogate_key(['virement_id', 'virement_leg']) }} as virement_leg_key,
    *
from legs
