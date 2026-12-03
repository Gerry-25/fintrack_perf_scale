-- ============================================================
-- DIM COMPTES SCD Type 2 — historisation des changements
-- ============================================================
-- Construite sur snapshot_comptes (stratégie check sur statut, KYC, AML,
-- email, type, segment, PEP).
--
-- Une ligne par version :
--   date_debut_validite  = dbt_valid_from
--   date_fin_validite    = dbt_valid_to, ou 9999-12-31 pour la version
--                          courante (permet un BETWEEN sans COALESCE côté BI)
--   is_current           = version ouverte
--   version_number       = 1, 2, 3… par compte
--   compte_version_key   = surrogate key (compte_id, date_debut_validite)
--
-- Jointure point-in-time depuis un fait :
--   on f.compte_id = d.compte_id
--  and f.date_transaction >= d.date_debut_validite
--  and f.date_transaction <  d.date_fin_validite
--
-- Contrainte « exactement une version courante par compte » : tests
-- `unique` (where is_current) + assert_scd2_une_version_courante_par_compte
-- + dbt_utils.mutually_exclusive_ranges (pas de chevauchement de versions).
-- ============================================================

{{
    config(
        materialized='table',
        tags=['marts', 'core', 'dim', 'scd2'],
        cluster_by=['compte_id']
    )
}}

with snapshot as (
    select * from {{ ref('snapshot_comptes') }}
),

versions as (
    select
        *,
        row_number() over (partition by compte_id order by dbt_valid_from) as version_number,
        count(*)     over (partition by compte_id)                         as nb_versions,
        lag(statut)    over (partition by compte_id order by dbt_valid_from) as statut_precedent,
        lag(kyc_level) over (partition by compte_id order by dbt_valid_from) as kyc_level_precedent,
        lag(aml_flag)  over (partition by compte_id order by dbt_valid_from) as aml_flag_precedent
    from snapshot
)

select
    {{ dbt_utils.generate_surrogate_key(['compte_id', 'dbt_valid_from']) }} as compte_version_key,
    compte_id,
    tenant_id,
    numero_compte,
    iban,
    email,
    type_compte,
    devise,
    statut,
    statut_precedent,
    kyc_level,
    kyc_level_precedent,
    kyc_date_verification,
    aml_flag,
    aml_flag_precedent,
    customer_segment,
    is_pep,
    risk_score,

    dbt_valid_from                                          as date_debut_validite,
    coalesce(dbt_valid_to, '9999-12-31'::timestamp_ntz)     as date_fin_validite,
    (dbt_valid_to is null)                                  as is_current,
    version_number,
    nb_versions,
    -- version fermée sans successeur = compte supprimé à la source (hard delete)
    (version_number = nb_versions and dbt_valid_to is not null) as is_deleted,

    dbt_scd_id,
    dbt_updated_at

from versions
