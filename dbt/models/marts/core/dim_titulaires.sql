-- DIM TITULAIRES — personnes physiques (une ligne par titulaire)
{{
    config(
        materialized='table',
        tags=['marts', 'core', 'dim', 'bridge']
    )
}}

with titulaires as (
    select * from {{ ref('stg_titulaires') }}
),

comptes_par_titulaire as (
    select
        titulaire_id,
        count(distinct compte_id) as nb_comptes_actuels,
        count_if(role_titulaire = 'co_titulaire') as nb_comptes_joints
    from {{ ref('stg_compte_titulaires') }}
    where date_fin is null
    group by titulaire_id
)

select
    t.titulaire_id,
    t.tenant_id,
    t.personne_hash,
    t.nom,
    t.prenom,
    t.date_naissance,
    datediff('year', t.date_naissance, current_date()) as age,
    t.pays_residence,
    t.email,
    t.langue,
    coalesce(c.nb_comptes_actuels, 0) as nb_comptes_actuels,
    coalesce(c.nb_comptes_joints, 0) as nb_comptes_joints,
    t.created_at

from titulaires t
left join comptes_par_titulaire c on t.titulaire_id = c.titulaire_id
