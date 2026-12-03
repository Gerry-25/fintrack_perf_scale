-- Liens compte ↔ titulaire. Intervalle de validité semi-ouvert
-- [date_debut, date_fin[ ; date_fin NULL = lien en cours.
{{
    config(
        materialized='view',
        tags=['staging', 'core', 'bridge']
    )
}}

with source as (
    select * from {{ source('fintrack_raw', 'raw_compte_titulaires') }}
)

select
    lien_id,
    compte_id,
    titulaire_id,
    lower(role_titulaire) as role_titulaire,
    coalesce(quote_part, 0)::number(9, 6) as quote_part,
    date_debut,
    date_fin,
    created_at,
    updated_at,
    _loaded_at

from source
where date_fin is null or date_fin > date_debut   -- liens d'une durée nulle : ignorés
