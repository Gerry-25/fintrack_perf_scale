-- ============================================================
-- DIM CATÉGORIES — hiérarchie récursive résolue
-- ============================================================
-- raw_categories porte un lien parent (categorie_parent_id) sur 3 niveaux :
--   Loisirs (racine) > Restaurant > Fast-food
--
-- Résolution par CTE récursive : l'ancre prend les racines, chaque
-- itération descend d'un niveau en concaténant le chemin.
--
-- Robustesse :
--   - Une catégorie dont le parent est inactif / absent est traitée comme
--     racine (sinon elle disparaîtrait silencieusement de la dimension) →
--     flag `is_orpheline`.
--   - Garde-fou anti-cycle : profondeur max 10 (un cycle parent ↔ enfant
--     dans le référentiel ferait boucler la récursion).
--   - Test associé : count(dim_categories) = count(stg_categories).
-- ============================================================

{{
    config(
        materialized='table',
        tags=['marts', 'core', 'dim']
    )
}}

with recursive

categories as (
    select * from {{ ref('stg_categories') }}
),

ancres as (
    select
        c.*,
        (c.categorie_parent_id is not null) as is_orpheline
    from categories c
    left join categories p on c.categorie_parent_id = p.categorie_id
    where c.categorie_parent_id is null      -- vraie racine
       or p.categorie_id is null             -- parent inactif ou inconnu
),

hierarchie (
    categorie_id, nom_categorie, type_categorie, groupe, categorie_parent_id,
    niveau_hierarchique_source, is_orpheline,
    niveau, chemin_complet, chemin_ids, id_racine, nom_racine
) as (
    -- Ancre : les racines
    select
        categorie_id,
        nom_categorie,
        type_categorie,
        groupe,
        categorie_parent_id,
        niveau_hierarchique,
        is_orpheline,
        1,
        nom_categorie::varchar(2000),
        categorie_id::varchar(500),
        categorie_id,
        nom_categorie::varchar(100)
    from ancres

    union all

    -- Récursion : les enfants des nœuds déjà résolus
    select
        enfant.categorie_id,
        enfant.nom_categorie,
        enfant.type_categorie,
        enfant.groupe,
        enfant.categorie_parent_id,
        enfant.niveau_hierarchique,
        false,
        parent.niveau + 1,
        parent.chemin_complet || ' > ' || enfant.nom_categorie,
        parent.chemin_ids || '/' || enfant.categorie_id::varchar,
        parent.id_racine,
        parent.nom_racine
    from categories enfant
    inner join hierarchie parent
        on enfant.categorie_parent_id = parent.categorie_id
    where parent.niveau < 10
),

parents as (
    select distinct categorie_parent_id
    from categories
    where categorie_parent_id is not null
)

select
    h.categorie_id,
    h.nom_categorie,
    h.type_categorie,
    h.groupe,
    h.categorie_parent_id,
    h.niveau,
    h.niveau_hierarchique_source,
    h.chemin_complet,
    h.chemin_ids,
    h.id_racine,
    h.nom_racine,
    h.is_orpheline,
    (p.categorie_parent_id is null) as is_feuille

from hierarchie h
left join parents p on p.categorie_parent_id = h.categorie_id
