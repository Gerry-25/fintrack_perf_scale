-- Détecte les écarts entre stg_transactions (vérité dédupliquée) et
-- fct_transactions :
--   a) transaction du grain absente du fait, ou statut / rapprochement différent
--   b) ligne du fait dont le statut source est sorti du grain (rejetee, …)
-- Cause attendue : mise à jour plus ancienne que la fenêtre de pruning du
-- MERGE (var merge_target_window_days) → à rattraper par le run hebdo élargi :
--   dbt build -s fct_transactions+ --vars '{merge_target_window_days: 3650, incremental_lookback_days: 8}'
{{ config(severity='warn', tags=['daily']) }}

with stg as (
    select transaction_id, statut, is_reconciled
    from {{ ref('stg_transactions') }}
    where is_reversal = false
),

fct as (
    select transaction_id, statut, is_reconciled
    from {{ ref('fct_transactions') }}
)

select
    coalesce(s.transaction_id, f.transaction_id) as transaction_id,
    s.statut        as statut_stg,
    f.statut        as statut_fct,
    s.is_reconciled as reconciled_stg,
    f.is_reconciled as reconciled_fct,
    case
        when f.transaction_id is null then 'absente_du_fait'
        when s.statut not in ('validee', 'en_attente') then 'devrait_etre_purgee'
        else 'attributs_divergents'
    end as anomalie
from stg s
full outer join fct f on s.transaction_id = f.transaction_id
where (s.statut in ('validee', 'en_attente') and f.transaction_id is null)
   or (f.transaction_id is not null and s.statut not in ('validee', 'en_attente'))
   or (f.transaction_id is not null and s.statut in ('validee', 'en_attente')
       and (s.statut <> f.statut or s.is_reconciled is distinct from f.is_reconciled))
