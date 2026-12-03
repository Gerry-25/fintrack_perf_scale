-- ============================================================
-- STAGING TRANSACTIONS — INCRÉMENTAL sur volume massif
-- ============================================================
-- Point d'entrée du volume : ~50-100M lignes. Stratégie : incremental
-- merge sur transaction_id.
--
-- RAW est append-only (CDC) : un changement de statut (en_attente →
-- validee) arrive comme une NOUVELLE ligne, avec un nouveau _loaded_at.
-- Donc :
--   1. On lit les lignes chargées depuis le dernier watermark (moins une
--      marge de sécurité var('incremental_lookback_days')).
--   2. On déduplique dans le lot (dernière version par transaction_id) :
--      sans ça, deux versions dans le même lot font échouer le MERGE
--      ("Duplicate row detected during DML action").
--   3. Le MERGE met à jour les colonnes mutables — Y COMPRIS _loaded_at.
--      Le squelette d'origine ne mettait pas _loaded_at à jour : la ligne
--      gardait son ancien _loaded_at et fct_transactions, qui lit stg sur
--      ce même watermark, ne voyait JAMAIS le changement de statut.
--
-- Pas de cluster_by ici : stg n'est lu en masse que par fct_transactions,
-- sur _loaded_at. L'ordre naturel d'insertion (≈ ordre de chargement, et
-- transaction_id croissant) donne le pruning gratuitement, y compris pour
-- la recherche des lignes à mettre à jour pendant le MERGE. Un clustering
-- (tenant, mois) le détruirait et coûterait du reclustering en continu.
-- ============================================================

{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        incremental_strategy='merge',
        merge_update_columns=[
            'statut', 'statut_precedent', 'date_traitement', 'date_settlement',
            'nb_tentatives', 'date_derniere_tentative', 'raison_rejet',
            'code_erreur', 'message_erreur',
            'aml_score', 'aml_flag', 'aml_reviewed_by', 'aml_review_date',
            'fraud_score', 'fraud_rules_triggered', 'is_flagged_for_review',
            'is_reconciled', 'date_reconciliation', 'reconciliation_batch_id',
            'updated_at', '_loaded_at'
        ],
        on_schema_change='append_new_columns',
        tags=['staging', 'transactions', 'incremental', 'critical']
    )
}}

with source as (
    select * from {{ source('fintrack_raw', 'raw_transactions') }}
    where true
    {% if is_incremental() %}
        and {{ incremental_watermark_filter('_loaded_at') }}
    {% endif %}
    {{ limit_data_in_dev('date_transaction') }}
),

-- Dernière version de chaque transaction dans le lot
dedup as (
    select * from source
    qualify row_number() over (
        partition by transaction_id
        order by _loaded_at desc, updated_at desc nulls last
    ) = 1
),

typage as (
    select
        transaction_id,
        external_transaction_id,
        tenant_id,
        compte_id,
        compte_source_iban,
        compte_dest_iban,

        -- Timestamps
        date_transaction::timestamp_ntz  as date_transaction,
        date_valeur::timestamp_ntz       as date_valeur,
        date_comptabilisation::timestamp_ntz as date_comptabilisation,
        date_reception::timestamp_ntz    as date_reception,
        date_traitement::timestamp_ntz   as date_traitement,
        date_settlement::timestamp_ntz   as date_settlement,

        -- Montants
        montant,
        upper(devise) as devise,
        montant_eur,
        taux_change_applique,
        coalesce(frais, 0) as frais,
        upper(frais_devise) as frais_devise,
        montant_net,

        lower(type_operation) as type_operation,
        lower(sens) as sens,

        case
            when lower(type_operation) = 'credit' then montant
            when lower(type_operation) = 'debit'  then -montant
        end as montant_signe,

        case
            when lower(type_operation) = 'credit' then montant_eur
            when lower(type_operation) = 'debit'  then -montant_eur
        end as montant_signe_eur,

        -- Catégorisation
        categorie_id,
        categorie_auto_detectee,
        confiance_categorie,
        sous_categorie,
        tags,

        -- Marchand
        marchand_nom,
        marchand_id,
        marchand_categorie,
        upper(marchand_pays) as marchand_pays,
        marchand_mcc,
        marchand_siret,

        -- Moyen de paiement
        lower(moyen_paiement) as moyen_paiement,
        carte_id,
        carte_last4,
        carte_type,
        carte_reseau,
        authentification_3ds,

        -- Contexte
        lower(canal) as canal,
        device_type,
        device_id,
        user_agent,
        ip_address,
        session_id,
        geolocation_lat,
        geolocation_lon,

        -- Statut
        lower(statut) as statut,
        statut_precedent,
        nb_tentatives,
        date_derniere_tentative,
        raison_rejet,
        code_erreur,
        message_erreur,

        -- AML/Fraud
        aml_score,
        aml_flag,
        aml_reviewed_by,
        aml_review_date,
        fraud_score,
        fraud_rules_triggered,
        is_flagged_for_review,

        -- Rapprochement
        is_reconciled,
        date_reconciliation,
        reconciliation_batch_id,
        external_reference,
        internal_reference,

        -- Description
        description,
        description_brute,
        description_enrichie,
        libelle_court,

        -- Metadata
        source_system,
        source_file_batch_id,
        created_at,
        updated_at,
        loaded_at,
        processing_version,
        is_test,
        is_reversal,
        original_transaction_id,
        _loaded_at

    from dedup
    where is_test = false  -- on exclut les transactions de test dès staging
)

select * from typage
