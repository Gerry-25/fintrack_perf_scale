{#-
    Query tags par MODÈLE — traçabilité fine des coûts (objectif CTO n°2).

    dbt-snowflake appelle `set_query_tag()` au début de chaque
    matérialisation et `unset_query_tag(original)` à la fin, sur la connexion
    du thread qui exécute le modèle. On surcharge l'implémentation Snowflake
    (dispatch namespace `dbt`) pour poser un tag JSON structuré :

        {"team":"data-eng","project":"fintrack","target":"prod",
         "model":"fct_transactions","materialized":"incremental",
         "layer":"marts","invocation_id":"…"}

    Exploitation (crédits réellement attribués par modèle) :

        select parse_json(q.query_tag):model::string as model,
               sum(a.credits_attributed_compute)       as credits
        from snowflake.account_usage.query_attribution_history a
        join snowflake.account_usage.query_history q using (query_id)
        where q.start_time > dateadd(day, -7, current_timestamp())
          and try_parse_json(q.query_tag):project = 'fintrack'
        group by 1 order by 2 desc;

    NB : le script fourni définissait `set_query_tag()` / `unset_query_tag()`
    au niveau projet, ce qui ÉCRASAIT les macros internes de dbt-snowflake
    (et `unset_query_tag()` sans argument cassait l'appel
    `unset_query_tag(original_query_tag)` des matérialisations).
-#}

{% macro fintrack_query_tag() -%}
    {%- set payload = {
        "team": "data-eng",
        "project": "fintrack",
        "target": target.name,
        "model": model.name if model is defined and model.name is defined else "run",
        "materialized": config.get("materialized", "n/a") if config is defined else "n/a",
        "layer": (model.fqn[1] if model is defined and model.fqn is defined and model.fqn | length > 2 else "n/a"),
        "invocation_id": invocation_id
    } -%}
    {{- return(tojson(payload)) -}}
{%- endmacro %}


{% macro snowflake__set_query_tag() -%}
    {%- set original_query_tag = get_current_query_tag() -%}
    {%- set custom = config.get('query_tag') -%}
    {%- set new_query_tag = custom if custom else fintrack_query_tag() -%}
    {%- do run_query("alter session set query_tag = '" ~ (new_query_tag | replace("'", "''")) ~ "'") -%}
    {{- return(original_query_tag) -}}
{%- endmacro %}


{% macro snowflake__unset_query_tag(original_query_tag) -%}
    {%- if original_query_tag -%}
        {%- do run_query("alter session set query_tag = '" ~ (original_query_tag | replace("'", "''")) ~ "'") -%}
    {%- else -%}
        {%- do run_query("alter session unset query_tag") -%}
    {%- endif -%}
{%- endmacro %}
