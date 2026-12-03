{% macro fct_transactions_columns() -%}
{#-
    Projection finale de fct_transactions (colonnes + types du contrat).
    Partagée par fct_transactions (merge) et fct_transactions_microbatch
    (prototype US 3.2) pour comparer les deux stratégies à iso-sortie.
    Attend une CTE amont exposant les colonnes de int_transactions_normalisees
    + taux_fx_eur, fx_source, montant_eur_calc.
    Toute modification doit être reportée dans _core.yml (contrat enforcé).
-#}
-- Clés
transaction_id::number(18, 0)                       as transaction_id,
external_transaction_id::varchar(50)                as external_transaction_id,
tenant_id::number(38, 0)                            as tenant_id,
compte_id::number(38, 0)                            as compte_id,
categorie_id::number(38, 0)                         as categorie_id,

-- Temporalité
date_transaction::timestamp_ntz                     as date_transaction,
jour_transaction::date                              as jour_transaction,
semaine_transaction::date                           as semaine_transaction,
mois_transaction::date                              as mois_transaction,
date_valeur::timestamp_ntz                          as date_valeur,
date_settlement::timestamp_ntz                      as date_settlement,

-- Montants
montant::number(15, 2)                              as montant,
devise::varchar(3)                                  as devise,
taux_fx_eur::number(18, 8)                          as taux_fx_eur,
fx_source::varchar(20)                              as fx_source,
montant_eur_calc::number(15, 2)                     as montant_eur,
montant_eur::number(15, 2)                          as montant_eur_source,
montant_signe::number(15, 2)                        as montant_signe,
(case when type_operation = 'debit' then -montant_eur_calc
      else montant_eur_calc end)::number(15, 2)     as montant_signe_eur,
frais::number(10, 2)                                as frais,
montant_net::number(15, 2)                          as montant_net,

-- Type et statut
type_operation::varchar(10)                         as type_operation,
sens::varchar(10)                                   as sens,
statut::varchar(30)                                 as statut,
moyen_paiement::varchar(20)                         as moyen_paiement,
canal::varchar(30)                                  as canal,

-- Enrichissements (attributs du compte au moment du chargement)
type_compte::varchar(20)                            as type_compte,
customer_segment::varchar(20)                       as customer_segment,
pays_compte::varchar(2)                             as pays_compte,
nom_categorie::varchar(100)                         as nom_categorie,
type_categorie::varchar(20)                         as type_categorie,
groupe::varchar(50)                                 as groupe,

-- Marchand
marchand_nom::varchar(200)                          as marchand_nom,
marchand_categorie::varchar(50)                     as marchand_categorie,
marchand_pays::varchar(2)                           as marchand_pays,
marchand_mcc::number(38, 0)                         as marchand_mcc,

-- Compliance
aml_score::number(6, 2)                             as aml_score,
aml_flag::varchar(30)                               as aml_flag,
fraud_score::number(6, 2)                           as fraud_score,
is_flagged_for_review::boolean                      as is_flagged_for_review,

-- Rapprochement
is_reconciled::boolean                              as is_reconciled,
reconciliation_batch_id::varchar(50)                as reconciliation_batch_id,

-- Metadata
source_system::varchar(50)                          as source_system,
created_at::timestamp_ntz                           as created_at,
updated_at::timestamp_ntz                           as updated_at,
_loaded_at::timestamp_ntz                           as _loaded_at
{%- endmacro %}
