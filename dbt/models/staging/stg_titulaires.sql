{{
    config(
        materialized='view',
        tags=['staging', 'core', 'bridge']
    )
}}

with source as (
    select * from {{ source('fintrack_raw', 'raw_titulaires') }}
)

select
    titulaire_id,
    tenant_id,
    -- PII : masking policies à poser (projet Sécurité)
    nom,
    prenom,
    {{ dbt_utils.generate_surrogate_key(['nom', 'prenom', 'date_naissance']) }} as personne_hash,
    date_naissance,
    upper(pays_residence) as pays_residence,
    lower(email) as email,
    lower(langue) as langue,
    created_at,
    _loaded_at

from source
