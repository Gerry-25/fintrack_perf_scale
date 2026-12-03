-- Virements internes — incremental merge, même logique CDC que stg_transactions.
{{
    config(
        materialized='incremental',
        unique_key='virement_id',
        incremental_strategy='merge',
        merge_update_columns=['statut', 'date_execution', 'frais', 'updated_at', '_loaded_at'],
        on_schema_change='append_new_columns',
        tags=['staging', 'virements', 'incremental']
    )
}}

with source as (
    select * from {{ source('fintrack_raw', 'raw_virements') }}
    where true
    {% if is_incremental() %}
        and {{ incremental_watermark_filter('_loaded_at') }}
    {% endif %}
    {{ limit_data_in_dev('date_virement') }}
),

dedup as (
    select * from source
    qualify row_number() over (
        partition by virement_id
        order by _loaded_at desc, updated_at desc nulls last
    ) = 1
)

select
    virement_id,
    tenant_id,
    compte_source_id,
    compte_dest_id,
    montant,
    upper(devise) as devise,
    date_virement::timestamp_ntz as date_virement,
    date_execution::timestamp_ntz as date_execution,
    motif,
    reference,
    lower(statut) as statut,
    lower(type_virement) as type_virement,
    coalesce(frais, 0) as frais,
    created_at,
    updated_at,
    _loaded_at

from dedup
