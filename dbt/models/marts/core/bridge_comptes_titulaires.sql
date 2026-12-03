-- ============================================================
-- BRIDGE COMPTES ↔ TITULAIRES (many-to-many historisé)
-- ============================================================
-- Un compte joint a plusieurs titulaires ; un titulaire peut détenir
-- plusieurs comptes. Les liens évoluent dans le temps (co-titulaire qui
-- sort, nouveau co-titulaire qui entre).
--
-- Grain : (compte_id, titulaire_id, date_debut) — un titulaire sur un
-- SEGMENT de temps où la composition du compte est stable.
--
-- Pourquoi segmenter ? L'allocation_factor doit sommer à 1 sur chaque
-- période. Si Paul sort le 1er mars et Marie entre le même jour, la part
-- d'Anne reste 0,5 mais elle est partagée avec deux personnes différentes
-- avant/après. On découpe donc la vie du compte aux dates de changement,
-- puis on normalise les quote-parts des titulaires présents sur chaque
-- segment :
--       allocation_factor = quote_part / Σ quote_part (segment)
-- Un mandataire (procuration) a quote_part = 0 → allocation 0 : il apparaît
-- dans la bridge (« qui a accès ? ») sans capter de dépenses.
-- Repli : un compte sans aucune quote-part positive sur un segment répartit
-- à parts égales entre ses titulaires (pas de dépense « perdue »).
--
-- Intervalles semi-ouverts [date_debut, date_fin[, date_fin NULL = en cours.
-- Usage type (ventilation des dépenses par personne physique) :
--   select b.titulaire_id, sum(f.montant_eur * b.allocation_factor)
--   from fct_transactions f
--   join bridge_comptes_titulaires b
--     on f.compte_id = b.compte_id
--    and f.jour_transaction >= b.date_debut
--    and (b.date_fin is null or f.jour_transaction < b.date_fin)
--   group by 1;
-- ============================================================

{{
    config(
        materialized='table',
        cluster_by=['compte_id'],
        tags=['marts', 'core', 'bridge']
    )
}}

with liens as (
    select
        compte_id,
        titulaire_id,
        role_titulaire,
        quote_part,
        date_debut,
        coalesce(date_fin, '9999-12-31'::date) as date_fin
    from {{ ref('stg_compte_titulaires') }}
),

-- Toutes les dates où la composition d'un compte change
bornes as (
    select compte_id, date_debut as borne from liens
    union
    select compte_id, date_fin as borne from liens
),

segments as (
    select
        compte_id,
        borne as segment_debut,
        lead(borne) over (partition by compte_id order by borne) as segment_fin
    from bornes
    qualify segment_fin is not null
),

-- Titulaires présents sur chaque segment
presences as (
    select
        s.compte_id,
        s.segment_debut,
        s.segment_fin,
        l.titulaire_id,
        l.role_titulaire,
        l.quote_part
    from segments s
    inner join liens l
        on l.compte_id = s.compte_id
       and l.date_debut <= s.segment_debut
       and l.date_fin   >= s.segment_fin
),

normalise as (
    select
        *,
        sum(quote_part) over (partition by compte_id, segment_debut) as somme_quotes,
        count_if(role_titulaire <> 'mandataire') over (partition by compte_id, segment_debut) as nb_titulaires_eco
    from presences
)

select
    {{ dbt_utils.generate_surrogate_key(['compte_id', 'titulaire_id', 'segment_debut']) }} as bridge_key,
    compte_id,
    titulaire_id,
    role_titulaire,
    quote_part,
    case
        when somme_quotes > 0 then round(quote_part / somme_quotes, 6)
        when role_titulaire <> 'mandataire' then round(1 / nullif(nb_titulaires_eco, 0), 6)
        else 0
    end as allocation_factor,
    segment_debut as date_debut,
    nullif(segment_fin, '9999-12-31'::date) as date_fin,
    (segment_fin = '9999-12-31'::date) as is_current,
    (role_titulaire = 'titulaire_principal') as is_primary

from normalise
