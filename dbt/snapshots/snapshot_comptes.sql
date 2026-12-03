{% snapshot snapshot_comptes %}

{#-
    SCD2 des comptes — piste d'audit KYC / statut / AML (US 4.1).

    Stratégie `check` : raw_comptes est une photo complète mise à jour en
    place, et son updated_at n'est pas fiable (non mis à jour par tous les
    systèmes sources) → on compare les colonnes surveillées.

    dbt 1.9 :
      - `schema` (et non plus `target_schema`) → passe par
        generate_schema_name : le snapshot est isolé en dev / CI au lieu
        d'écrire dans le schéma SNAPSHOTS partagé de la prod ;
      - `hard_deletes='invalidate'` remplace `invalidate_hard_deletes=True`
        (déprécié) : un compte disparu de la source voit sa version fermée.
-#}

{{
    config(
        unique_key='compte_id',
        strategy='check',
        check_cols=['statut', 'kyc_level', 'aml_flag', 'email',
                    'type_compte', 'customer_segment', 'is_pep'],
        hard_deletes='invalidate'
    )
}}

select
    compte_id,
    tenant_id,
    numero_compte,
    iban,
    email,
    nom_client,
    prenom_client,
    type_compte,
    devise,
    statut,
    kyc_level,
    kyc_date_verification,
    aml_flag,
    customer_segment,
    is_pep,
    risk_score,
    updated_at

from {{ source('fintrack_raw', 'raw_comptes') }}

{% endsnapshot %}
